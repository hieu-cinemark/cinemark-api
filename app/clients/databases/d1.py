"""Tầng truyền tải Cloudflare D1 - nơi duy nhất biết "database D1" nghĩa là HTTP query
API của Cloudflare hay một bản SQLite sao chép ở local (xem DB_MODE trong
app/core/config/). Mọi repository (app/repositories/d1/*) đều gọi d1_query() ở
đây thay vì đụng thẳng vào sqlite3/httpx, nên sau này có đổi (sang hẳn một kiểu lưu trữ khác, hoặc chỉ là API của D1 thay
đổi) thì chỉ có đúng một chỗ phải sửa.

Tầng này đứng riêng, tách khỏi các repository theo từng bảng, để repository chỉ phụ thuộc một
chiều vào đây (không import vòng)."""

from __future__ import annotations

import asyncio
import contextvars
import sqlite3
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import httpx

from app.core.config import settings
from app.core.logging import get_logger

logger = get_logger(__name__)

_BASE_URL = "https://api.cloudflare.com/client/v4"
D1_DATABASES: tuple[str, ...] = ("scraper", "app", "config")

_local_conn: sqlite3.Connection | None = None
_local_lock = threading.Lock()
_logged_db_target = False

# HTTP client dùng chung cho chế độ remote + giới hạn số request đồng thời. Tạo một
# AsyncClient mới cho mỗi query (bắt tay TLS với api.cloudflare.com) khi dashboard
# gọi dồn /stats/* cùng lúc với các lượt ghi của ingest sẽ làm nghẽn event loop, và đã
# từng treo cả API (kể cả /health) sau khi chuyển sang DB_MODE=remote.
_http_client: httpx.AsyncClient | None = None
_http_client_lock = asyncio.Lock()
# 8 cho service API (giữ dashboard không treo); service ingest đặt D1_MAX_CONCURRENCY cao hơn để xử lý kịp hàng tồn Kafka.
_remote_sem = asyncio.Semaphore(settings.d1_max_concurrency)
_READ_TIMEOUT_RETRIES = 2


class D1Unavailable(Exception):
    """D1 tạm thời không trả lời được (mạng, 5xx, quá tải, hết hạn mức) - chỉ raise trong d1_strict()."""


# Mặc định d1_query trả None khi lỗi, cùng giá trị với "không có gì" của nhiều repository (get_keyword, get_post_by_external_id...).
# Chỗ cần phân biệt hai việc đó (ingest: lỗi D1 thì thử lại, không có dòng thì bỏ) bọc lời gọi trong d1_strict() thay vì sửa
# từng repository. Contextvar nên chỉ có tác dụng trong task asyncio hiện tại. Lỗi SQL cố định (400 thường) vẫn trả None:
# các migration idempotent chờ lỗi "duplicate column" như trước.
_strict: contextvars.ContextVar[bool] = contextvars.ContextVar("d1_strict", default=False)

# Body của HTTP 400 mà vẫn là lỗi tạm của D1, không phải lỗi SQL.
_TRANSIENT_400_MARKERS = ("overloaded", "network connection lost", "reset", "timeout", "timed out", "try again")


@contextmanager
def d1_strict() -> Iterator[None]:
    """Thực thi truy vấn D1 và báo lỗi trực tiếp cho bên gọi."""
    token = _strict.set(True)

    try:
        yield
    finally:
        _strict.reset(token)


def _unavailable(detail: str) -> None:
    if _strict.get():
        raise D1Unavailable(detail)


def _get_local_conn() -> sqlite3.Connection:
    """Lấy `local_conn`."""
    global _local_conn

    if _local_conn is None:
        # timeout=30: mặc định của stdlib (5s) chính là cái đã hết hạn thành lỗi "database
        # is locked" (đã xác nhận thực tế 2026-09-17 - cứ khoảng 5s lại có một loạt lỗi này
        # trong lúc scripts/tools/pull_local_db.py đang dựng lại chính file này song song) - 30s dư
        # sức chờ hết thời gian giữ khoá của một lệnh INSERT/UPDATE, không chỉ riêng lần dựng
        # lại vài phút thỉnh thoảng của script đó.
        #
        # Chế độ journal WAL: mặc định của stdlib (DELETE/rollback-journal) khoá độc quyền
        # *toàn bộ file* trong suốt một lần ghi, chặn cả những lượt đọc không liên quan - WAL
        # cho phép đọc tiếp trên snapshot đã commit gần nhất trong khi đang có lượt ghi, đúng
        # thứ mà các endpoint dashboard đọc nhiều của service này cần khi chạy song song với
        # các lượt ghi từ Kafka.
        conn = sqlite3.connect(settings.local_db_path, check_same_thread=False, timeout=30.0)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=30000")
        conn.row_factory = sqlite3.Row
        _local_conn = conn

    return _local_conn


def _run_local_query(sql: str, params: list[Any] | None) -> list[dict[str, Any]]:
    """Chạy đồng bộ trên một worker thread (xem d1_query bên dưới) - sqlite3 của stdlib
    Python không có API async, và chặn thẳng event loop sẽ làm treo mọi request khác
    đang xử lý trong suốt thời gian chạy query.

    Args:
        sql: Câu lệnh SQL cần thực thi.
        params: Các tham số kèm theo.
    """
    conn = _get_local_conn()
    # Một connection dùng chung, nhiều worker asyncio.to_thread - nếu không khoá, SQLite
    # sẽ chạy xen kẽ execute/fetch và raise "bad parameter or other API misuse" /
    # IndexError ở dict(row).
    with _local_lock:
        cursor = conn.execute(sql, params or [])
        # HTTP API của D1 trả về [] (không phải lỗi) cho INSERT/UPDATE/DELETE thành công mà
        # không có dòng nào trả về - làm giống vậy ở đây để kiểm tra `is None` (thất bại) so
        # với `[]`/các dòng (thành công) của chỗ gọi chạy giống hệt nhau ở cả hai chế độ.
        rows = [] if cursor.description is None else [dict(row) for row in cursor.fetchall()]
        # Commit mỗi khi câu lệnh đã mở một transaction ghi - kể cả DML có trả về dòng
        # (DELETE/UPDATE ... RETURNING), nếu không nó sẽ giữ khoá ghi và bị rollback khi tiến
        # trình thoát.
        if conn.in_transaction:
            conn.commit()

        return rows


def _database_id(database: str) -> str | None:
    """scraper = cinemark-scraper (mặc định); app = cinemark-db; config = cinemark-config-db (xem config.py).

    Args:
        database: Tên cơ sở dữ liệu đích.
    """

    return {
        "scraper": settings.cloudflare_d1_database_id,
        "app": settings.cloudflare_d1_app_database_id,
        "config": settings.cloudflare_d1_config_database_id,
    }.get(database)


def database_configured(database: str) -> bool:
    """Database D1 này đã có `database_id` trong cấu hình chưa (chưa có thì mọi truy vấn tới nó trả None).

    Args:
        database: Tên cơ sở dữ liệu đích.
    """
    return bool(_database_id(database))


def _configured() -> bool:
    if settings.db_mode == "local":
        return Path(settings.local_db_path).exists()

    return bool(settings.cloudflare_account_id and settings.cloudflare_api_token and settings.cloudflare_d1_database_id)


async def _get_http_client() -> httpx.AsyncClient:
    """Lấy `http_client`."""
    global _http_client

    if _http_client is not None and not _http_client.is_closed:
        return _http_client
    async with _http_client_lock:
        if _http_client is not None and not _http_client.is_closed:
            return _http_client
        # Timeout mặc định được ghi đè cho từng request bên dưới; limits giúp một lần refresh
        # dashboard không mở hàng chục phiên TLS tới Cloudflare.
        _http_client = httpx.AsyncClient(
            timeout=httpx.Timeout(30.0, connect=10.0),
            limits=httpx.Limits(max_connections=16, max_keepalive_connections=8),
        )

        return _http_client


# Mã lỗi Cloudflare 7429 = "D1 DB storage operation exceeded timeout which caused
# object to be reset". HTTP API trả lỗi này dưới dạng 429 với body JSON có
# `errors[0].code` là 7429; storage object ở trạng thái từ chối 429 này khoảng 30-60s
# trong lúc Cloudflare dựng lại handle bên dưới. Một chỗ gọi đơn giản (hành vi hiện
# tại) chỉ trả về None ở lần 429 đầu tiên rồi dashboard / scheduler đi tiếp, nhưng
# một job theo lịch chạy đúng trong khoảng đó sẽ thất bại liên tục từng request một
# trong suốt thời gian backoff - đúng kiểu lỗi dây chuyền đã hiện ra thành
# scheduled_crawl_firing -> d1_request_failed (429) trong log của người vận hành. Thử
# lại với backoff tăng dần tới khoảng 60s là phủ hết khoảng backoff mà không giữ event
# loop lâu hơn mức một request dashboard bình thường nên chờ.
_D1_STORAGE_BACKOFF_MAX_RETRIES = 4
_D1_STORAGE_BACKOFF_BASE_SECONDS = 2.0
_D1_STORAGE_BACKOFF_CAP_SECONDS = 30.0


def _is_storage_backoff_response(status_code: int, body_text: str) -> bool:
    """True nếu lỗi 429 này là trường hợp backoff storage của Cloudflare có thể tự hồi
    phục (mã 7429) chứ không phải lỗi auth/quota vĩnh viễn. So khớp theo chuỗi con của
    mã lỗi - body có dạng '{"success":false,"errors":[{"code":7429,"message":"..."}]}'
    và không cần parse JSON chỉ để kiểm tra chừng này.

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """

    if status_code != 429:
        return False

    return "7429" in body_text


def _log_db_target_once() -> None:
    """Log đích database (local/remote) đúng một lần cho mỗi tiến trình, ở lần truy vấn đầu tiên."""
    global _logged_db_target

    if _logged_db_target:
        return
    _logged_db_target = True
    logger.info(
        "d1_target",
        mode=settings.db_mode,
        path=settings.local_db_path if settings.db_mode == "local" else None,
    )


async def _query_local(sql: str, params: list[Any] | None, quiet: bool) -> list[dict[str, Any]] | None:
    """Chạy câu SQL trên bản SQLite local (trong thread riêng). Lỗi sqlite thì trả None, riêng lỗi khoá/bận thì coi là D1
    tạm thời không dùng được (raise D1Unavailable trong d1_strict())."""

    try:
        return await asyncio.to_thread(_run_local_query, sql, params)
    except (sqlite3.Error, IndexError) as exc:
        if not quiet:
            logger.warning("local_db_query_failed", error=exc, sql=sql[:200])

        if isinstance(exc, sqlite3.OperationalError) and ("locked" in str(exc) or "busy" in str(exc)):
            return _unavailable(str(exc))

        return None


def _is_retryable_read_timeout(sql: str, exc: httpx.HTTPError, attempt: int) -> bool:
    """D1 chạy tuần tự từng câu: một câu nặng của tiến trình khác (ingest, Worker) làm câu SELECT nhỏ ở đây
    quá giờ (tra một phim theo id hết 10 giây). Câu chỉ đọc thì thử lại an toàn - tối đa 2 lần,
    chờ lâu dần; câu ghi không thử lại (có thể đã chạy xong ở D1, ghi lại sẽ thành hai lần).

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """
    read_only = sql.lstrip().upper().startswith(("SELECT", "WITH"))

    return read_only and isinstance(exc, httpx.TimeoutException) and attempt < _READ_TIMEOUT_RETRIES


def _request_failed(exc: httpx.HTTPError, attempt: int, quiet: bool) -> None:
    """Request không tới được D1 (mạng, timeout hết lượt thử): log rồi báo không dùng được (raise trong d1_strict())."""

    if not quiet:
        logger.warning(
            "d1_request_failed",
            error=exc,
            attempt=attempt,
        )

    return _unavailable(f"{type(exc).__name__}: {exc}")


async def _post_query(
    url: str, headers: dict[str, str], sql: str | list[tuple[str, list[Any]]], params: list[Any] | None, timeout: float
) -> httpx.Response:
    """Gửi một request tới HTTP API của D1 qua HTTP client dùng chung, trong giới hạn số request đồng thời.

    Args:
        url: Địa chỉ URL cần xử lý.
        headers: Các header của yêu cầu HTTP.
        sql: Câu lệnh SQL cần thực thi.
        params: Các tham số kèm theo.
        timeout: Thời gian chờ tối đa.
    """

    if isinstance(sql, str):
        body = {"sql": sql, "params": params or []}
    else:
        body = {"batch": [{"sql": statement, "params": args} for statement, args in sql]}
    async with _remote_sem:
        client = await _get_http_client()

        return await client.post(
            url,
            headers=headers,
            json=body,
            timeout=timeout,
        )


async def _wait_storage_backoff(resp: httpx.Response, attempt: int) -> None:
    """Log rồi ngủ theo backoff tăng dần (có trần) trước lần thử lại thứ `attempt` sau lỗi 7429."""
    sleep_seconds = min(_D1_STORAGE_BACKOFF_CAP_SECONDS, _D1_STORAGE_BACKOFF_BASE_SECONDS * (2 ** (attempt - 1)))
    logger.warning(
        "d1_storage_backoff_retry",
        status=resp.status_code,
        body=resp.text[:200],
        attempt=attempt,
        sleep_seconds=sleep_seconds,
    )
    await asyncio.sleep(sleep_seconds)


def _parse_response(resp: httpx.Response, quiet: bool) -> list[dict[str, Any]] | None:
    """Đọc phản hồi cuối cùng của D1: các dòng kết quả, hoặc None (kèm raise trong d1_strict() với lỗi tạm thời)."""

    if resp.status_code >= 400:
        if not quiet:
            logger.warning("d1_request_failed", status=resp.status_code, body=resp.text[:500])
        body = resp.text.lower()

        if resp.status_code != 400 or any(marker in body for marker in _TRANSIENT_400_MARKERS):
            return _unavailable(f"d1_http_{resp.status_code}")

        return None

    data = resp.json()

    if not data.get("success"):
        if not quiet:
            logger.warning("d1_query_failed", errors=data.get("errors"))

        return _unavailable("d1_query_failed")

    results = data.get("result") or []

    if any(result.get("success") is False for result in results):
        return _unavailable("d1_query_failed")

    return results[0].get("results", []) if results else []


async def _query_remote(
    sql: str | list[tuple[str, list[Any]]],
    params: list[Any] | None,
    database_id: str | None,
    quiet: bool,
    timeout: float,
    max_retries: int,
) -> list[dict[str, Any]] | None:
    """Gửi câu SQL tới HTTP API của Cloudflare D1, thử lại khi timeout (câu đọc) hoặc 429 backoff storage (mã 7429)."""
    url = f"{_BASE_URL}/accounts/{settings.cloudflare_account_id}/d1/database/{database_id}/query"
    headers = {"Authorization": f"Bearer {settings.cloudflare_api_token}"}

    attempt = 0

    while True:
        try:
            resp = await _post_query(url, headers, sql, params, timeout)
        except httpx.HTTPError as exc:
            if isinstance(sql, str) and _is_retryable_read_timeout(sql, exc, attempt):
                attempt += 1
                logger.info("d1_read_timeout_retry", attempt=attempt, timeout=timeout)
                await asyncio.sleep(attempt)
                continue
            return _request_failed(exc, attempt, quiet)

        # 429 do backoff storage: thử lại với backoff, không coi là lỗi hẳn. Đây là loại 429
        # DUY NHẤT được thử lại - rate-limit thật (body không có mã 7429) hoặc lỗi 4xx
        # auth/quota vẫn trả về None cho chỗ gọi để các nhánh xử lý lỗi hiện có không đổi.
        if resp.status_code == 429 and _is_storage_backoff_response(resp.status_code, resp.text):
            attempt += 1
            if attempt > max_retries:
                if not quiet:
                    logger.warning(
                        "d1_storage_backoff_retries_exhausted",
                        status=resp.status_code,
                        body=resp.text[:500],
                        attempts=attempt - 1,
                    )
                return _unavailable("d1_storage_backoff_retries_exhausted")
            await _wait_storage_backoff(resp, attempt)
            continue

        return _parse_response(resp, quiet)


async def d1_query(
    sql: str,
    params: list[Any] | None = None,
    *,
    quiet: bool = False,
    timeout: float = 10.0,
    max_retries: int = _D1_STORAGE_BACKOFF_MAX_RETRIES,
    database: str = "scraper",
) -> list[dict[str, Any]] | None:
    """Chạy một câu SQL trên database D1 đã cấu hình. Trả về các dòng kết quả, hoặc None
    nếu D1 chưa được cấu hình hoặc lời gọi thất bại. quiet=True bỏ qua log lỗi (dùng cho
    migration idempotent vốn chờ lỗi 'duplicate column' trên DB đã migrate rồi).

    Khi gặp 429 backoff storage của D1 Cloudflare (mã lỗi 7429), thử lại với backoff
    tăng dần tối đa max_retries lần - xem _D1_STORAGE_BACKOFF_MAX_RETRIES. Cả chuỗi thử
    lại bị giới hạn khoảng 60s tổng thời gian sleep để một request dashboard không bị
    treo vì một database hỏng hẳn; nếu lần thử nào cũng 429 thì hàm vẫn trả về None kèm
    một log cảnh báo cuối cùng để chỗ gọi tự quyết định làm gì."""

    if not _configured():
        return _unavailable("d1_not_configured")
    database_id = _database_id(database)

    if database != "scraper" and not database_id:
        return _unavailable(f"d1_{database}_not_configured")

    _log_db_target_once()

    if settings.db_mode == "local" and database == "scraper":
        return await _query_local(sql, params, quiet)

    return await _query_remote(sql, params, database_id, quiet, timeout, max_retries)


def _run_local_batch(statements: list[tuple[str, list[Any]]]) -> None:
    """Giữ khóa SQLite đến khi tất cả câu lệnh đã commit hoặc rollback."""
    with _local_lock, _get_local_conn() as conn:
        for statement, params in statements:
            conn.execute(statement, params)


async def d1_scraper_batch(statements: list[tuple[str, list[Any]]]) -> bool:
    """Gửi toàn bộ thay đổi trong một giao dịch tới cơ sở dữ liệu scraper.

    Args:
        statements: Các câu SQL và tham số theo thứ tự thực thi.

    Returns:
        True khi giao dịch thành công. Khi mất phản hồi, bên gọi cần đọc lại
        mốc tính trước khi quyết định chạy lại.
    """
    if not statements:
        return True
    if settings.db_mode == "local":
        try:
            await asyncio.to_thread(_run_local_batch, statements)
        except sqlite3.Error as exc:
            logger.warning("d1_query_failed", errors=[str(exc)])
            return False
        return True
    database_id = _database_id("scraper")
    if not _configured() or not database_id:
        _unavailable("d1_not_configured")
        return False
    result = await _query_remote(statements, None, database_id, False, 60.0, _D1_STORAGE_BACKOFF_MAX_RETRIES)
    return result is not None


async def d1_app_batch(statements: list[tuple[str, list[Any]]]) -> bool:
    """Ghi một batch nguyên tử vào D1 app, dùng chung client và backoff của truy vấn đơn."""
    database_id = _database_id("app")

    if not database_id or not settings.cloudflare_account_id or not settings.cloudflare_api_token:
        _unavailable("d1_app_not_configured")

        return False

    _log_db_target_once()
    result = await _query_remote(statements, None, database_id, False, 30.0, _D1_STORAGE_BACKOFF_MAX_RETRIES)

    return result is not None


def _as_int(value: Any) -> int:
    try:
        return int(value or 0)
    except TypeError, ValueError:
        return 0


async def get_database_size(database: str = "scraper") -> int | None:
    """Dung lượng hiện tại (bytes) của database D1 qua Cloudflare REST API (hoặc file local khi db_mode=local).

    Args:
        database: Tên cơ sở dữ liệu đích (mặc định `'scraper'`).

    Returns:
        Số nguyên xác định được hoặc `None` khi không tạo được kết quả.
    """
    if settings.db_mode == "local" and database == "scraper":
        local_path = Path(settings.local_db_path)
        return local_path.stat().st_size if local_path.exists() else None

    database_id = _database_id(database)

    if not database_id or not settings.cloudflare_account_id or not settings.cloudflare_api_token:
        return None

    url = f"{_BASE_URL}/accounts/{settings.cloudflare_account_id}/d1/database/{database_id}"
    headers = {"Authorization": f"Bearer {settings.cloudflare_api_token}"}

    try:
        async with _remote_sem:
            client = await _get_http_client()
            resp = await client.get(url, headers=headers, timeout=15.0)
        if resp.status_code != 200:
            logger.warning("d1_size_query_failed", database=database, status_code=resp.status_code)
            return None
        payload = resp.json()
        result = payload.get("result") if isinstance(payload, dict) else None
        if not isinstance(result, dict):
            return None
        file_size = result.get("file_size")
        return int(file_size) if file_size is not None else None
    except Exception as exc:  # noqa: BLE001 - kiểm tra cảnh báo không làm treo ops_alerts
        logger.warning("d1_size_query_failed", database=database, error=exc)
        return None

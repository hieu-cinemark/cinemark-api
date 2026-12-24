"""Lấy link ảnh của bài, tải ảnh (có giới hạn dung lượng / loại file) và dựng khoá R2."""

from __future__ import annotations

import asyncio
import hashlib
import ipaddress
import socket
from dataclasses import dataclass
from urllib.parse import urljoin, urlparse

import httpx

from app.core.config import settings
from app.services.attack.posts import post_image_urls

R2_PREFIX = "media/posts"
DOWNLOAD_TIMEOUT_SECONDS = 15.0
USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/141.0 Safari/537.36"
)

MAX_REDIRECTS = 3
REDIRECT_STATUS = {301, 302, 303, 307, 308}

# Chỉ tải từ CDN ảnh của các nền tảng (host trùng hoặc là tên miền con). Host thật thấy trong dữ liệu: *.fbcdn.net (FB, Threads),
# *.cdninstagram.com (Threads), *.tiktokcdn.com (TikTok), *.ytimg.com (YouTube).
ALLOWED_HOST_SUFFIXES = (
    "fbcdn.net",
    "cdninstagram.com",
    "tiktokcdn.com",
    "tiktokcdn-us.com",
    "tiktokcdn-eu.com",
    "ibyteimg.com",
    "byteimg.com",
    "byteicdn.com",
    "muscdn.com",
    "ytimg.com",
    "ggpht.com",
)

# Mã HTTP chết hẳn: link hết hạn / bị chặn, thử lại cũng vô ích.
PERMANENT_STATUS = {400, 401, 403, 404, 410}

CONTENT_TYPE_EXT = {
    "image/jpeg": "jpg",
    "image/jpg": "jpg",
    "image/png": "png",
    "image/webp": "webp",
    "image/gif": "gif",
    "image/avif": "avif",
    "image/heic": "heic",
}


@dataclass
class Downloaded:
    """Kết quả tải một ảnh: `data` có khi thành công; `permanent` = lỗi chết hẳn (không thử lại)."""

    data: bytes | None = None
    content_type: str = ""
    permanent: bool = False
    reason: str = ""


def is_allowed_url(url: str) -> bool:
    """Link được phép tải: https, không có user:pass, cổng mặc định, host thuộc ALLOWED_HOST_SUFFIXES (khớp cả tên miền, không khớp chuỗi con)."""

    try:
        parsed = urlparse(url)
        port = parsed.port
    except ValueError:
        return False

    if parsed.scheme != "https" or parsed.username or parsed.password or port not in (None, 443):
        return False
    host = (parsed.hostname or "").lower()

    return any(host == suffix or host.endswith("." + suffix) for suffix in ALLOWED_HOST_SUFFIXES)


def extract_image_urls(media_json: str | None, raw_cover: str | None, limit: int | None = None) -> list[str]:
    """Link ảnh của bài (ảnh đính kèm, ảnh bìa, thumbnail), bỏ link video, tối đa `limit` (mặc định theo cấu hình)."""

    if limit is None:
        limit = settings.post_image_archive_max_images

    # Lấy dư rồi lọc theo allow-list, để link lạ không chiếm chỗ của link hợp lệ.
    urls = post_image_urls(media_json, raw_cover, limit=limit * 3)

    return [url for url in urls if is_allowed_url(url)][:limit]


def url_hash(url: str) -> str:
    """Băm ngắn của link ảnh (lưu trong metadata R2, không lưu link ký có token)."""

    return hashlib.sha256(url.encode()).hexdigest()[:16]


def month_of(posted_at: str | None, scraped_at: str | None) -> str:
    """Tháng YYYY-MM trong khoá R2: ngày đăng bài, thiếu thì ngày thu bài, thiếu nữa thì 'unknown'."""

    for value in (posted_at, scraped_at):
        if isinstance(value, str) and len(value) >= 7 and value[4] == "-":
            return value[:7]

    return "unknown"


# Lưu ý khoá R2: tháng lấy từ posted_at (thiếu thì scraped_at) nên cùng một bài luôn ra cùng tháng; số thứ tự <n> đếm theo ảnh
# TẢI ĐƯỢC (ảnh lỗi bị bỏ qua nên n liền mạch, có thể lệch vị trí link gốc); đuôi file suy ra từ content-type.
def post_prefix(platform: str, month: str, post_id: str) -> str:
    """Tiền tố R2 của mọi ảnh một bài: media/posts/<platform>/<YYYY-MM>/<post_id>/."""

    return f"{R2_PREFIX}/{platform}/{month}/{post_id}/"


def image_key(platform: str, month: str, post_id: str, index: int, ext: str) -> str:
    """Khoá R2 ảnh thứ `index` (từ 0) của bài: media/posts/<platform>/<YYYY-MM>/<post_id>/<n>.<ext>."""

    return f"{post_prefix(platform, month, post_id)}{index}.{ext}"


def guess_ext(content_type: str, url: str) -> str:
    """Đuôi file theo content-type, không rõ thì theo đuôi trong link, cuối cùng 'jpg'."""

    base = content_type.split(";")[0].strip().lower()

    if base in CONTENT_TYPE_EXT:
        return CONTENT_TYPE_EXT[base]
    suffix = urlparse(url).path.rsplit(".", 1)[-1].lower()

    if suffix in set(CONTENT_TYPE_EXT.values()):
        return suffix

    return "jpg"


async def host_is_public(host: str) -> bool:
    """Tên miền trỏ toàn về IP công cộng (không loopback / riêng tư / link-local / dành riêng / multicast). Lỗi DNS = không an toàn."""

    try:
        infos = await asyncio.get_running_loop().getaddrinfo(host, 443, type=socket.SOCK_STREAM)
    except OSError, UnicodeError:
        return False

    if not infos:
        return False

    for info in infos:
        try:
            ip = ipaddress.ip_address(info[4][0])
        except ValueError:
            return False

        if not ip.is_global or ip.is_multicast:
            return False

    return True


async def _fetch_following(client: httpx.AsyncClient, url: str, max_bytes: int) -> Downloaded:
    """Tải `url`, tự theo chuyển hướng tối đa MAX_REDIRECTS lần; mỗi bước kiểm tra lại link (https, tên miền cho phép, IP công cộng)."""

    current = url

    for _ in range(MAX_REDIRECTS + 1):
        if not is_allowed_url(current):
            return Downloaded(permanent=True, reason="url_not_allowed")
        host = urlparse(current).hostname or ""

        if not await host_is_public(host):
            return Downloaded(permanent=True, reason="host_not_public")

        async with client.stream("GET", current) as response:
            if response.status_code in REDIRECT_STATUS:
                location = response.headers.get("location")

                if not location:
                    return Downloaded(permanent=True, reason="redirect_without_location")
                current = urljoin(current, location)

                continue

            if response.status_code != 200:
                return Downloaded(
                    permanent=response.status_code in PERMANENT_STATUS, reason=f"http_{response.status_code}"
                )
            content_type = response.headers.get("content-type", "").split(";")[0].strip().lower()

            if content_type not in CONTENT_TYPE_EXT:
                return Downloaded(permanent=True, reason="unsupported_type")
            declared = response.headers.get("content-length")

            if declared and declared.isdigit() and int(declared) > max_bytes:
                return Downloaded(permanent=True, reason="too_large")
            chunks: list[bytes] = []
            size = 0

            async for chunk in response.aiter_bytes():
                size += len(chunk)

                if size > max_bytes:
                    return Downloaded(permanent=True, reason="too_large")
                chunks.append(chunk)

            if size == 0:
                return Downloaded(permanent=True, reason="empty")

            return Downloaded(data=b"".join(chunks), content_type=content_type)

    return Downloaded(permanent=True, reason="too_many_redirects")


async def download_image(client: httpx.AsyncClient, url: str, max_bytes: int | None = None) -> Downloaded:
    """Tải một ảnh an toàn: chỉ https tới tên miền CDN trong allow-list, IP công cộng, ≤ MAX_REDIRECTS chuyển hướng, loại ảnh trong
    CONTENT_TYPE_EXT (không svg), tối đa `max_bytes`, và tổng thời gian ≤ DOWNLOAD_TIMEOUT_SECONDS (kể cả đọc dần thân ảnh)."""

    if max_bytes is None:
        max_bytes = settings.post_image_archive_max_bytes

    try:
        async with asyncio.timeout(DOWNLOAD_TIMEOUT_SECONDS):
            return await _fetch_following(client, url, max_bytes)
    except TimeoutError:
        return Downloaded(permanent=False, reason="timeout")
    except httpx.InvalidURL, httpx.StreamError, ValueError, UnicodeError:
        return Downloaded(permanent=True, reason="bad_response_or_url")
    except httpx.HTTPError as exc:
        return Downloaded(permanent=False, reason=type(exc).__name__)


def new_client() -> httpx.AsyncClient:
    """Client tải ảnh: timeout 15 giây, KHÔNG tự chuyển hướng (download_image tự theo và kiểm tra từng bước), User-Agent trình duyệt."""

    return httpx.AsyncClient(
        timeout=DOWNLOAD_TIMEOUT_SECONDS,
        follow_redirects=False,
        headers={"User-Agent": USER_AGENT},
    )

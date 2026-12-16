"""Client Google Drive chỉ-đọc (service account) cho job gom mặt: lấy thumbnail ảnh."""

from __future__ import annotations

import asyncio
import json
import re
from pathlib import Path

import anyio
import httpx
from google.auth.transport.requests import Request
from google.oauth2 import service_account

from app.core.config import settings

_SCOPES = ["https://www.googleapis.com/auth/drive.readonly"]
_API = "https://www.googleapis.com/drive/v3/files"
_MAX_ORIGINAL_BYTES = 40 * 1024 * 1024

# Giới hạn kích thước video và bộ đệm khi tải.
_MAX_VIDEO_BYTES = 2 * 1024**3  # 2 GiB
_DOWNLOAD_CHUNK_SIZE = 1024 * 1024  # 1 MiB

_creds: service_account.Credentials | None = None
_client: httpx.AsyncClient | None = None
_lock = asyncio.Lock()


def configured() -> bool:
    """Có khoá service account hay chưa (chưa có thì job tự bỏ qua)."""

    return bool(settings.google_service_account_json)


async def _token() -> str:
    """Access token, tự làm mới khi sắp hết hạn. refresh() là hàm đồng bộ nên chạy trong thread."""
    global _creds

    async with _lock:
        if _creds is None:
            info = json.loads(settings.google_service_account_json or "{}")
            _creds = service_account.Credentials.from_service_account_info(info, scopes=_SCOPES)

        if not _creds.valid:
            await asyncio.to_thread(_creds.refresh, Request())

        return _creds.token


def _http() -> httpx.AsyncClient:
    """Client dùng chung, giữ kết nối."""
    global _client

    if _client is None:
        _client = httpx.AsyncClient(timeout=60.0, follow_redirects=True)

    return _client


async def fetch_image(file_id: str, size: int = 1600) -> bytes | None:
    """Bytes ảnh cạnh dài ~size px. Lấy thumbnailLink MỚI (link lưu trong DB hết hạn sau vài giờ);
    không có thumbnail và file < 40MB thì tải bản gốc. None nếu không lấy được."""
    headers = {
        "Authorization": f"Bearer {await _token()}",
    }

    meta = await _http().get(
        f"{_API}/{file_id}",
        params={
            "fields": "thumbnailLink,size",
            "supportsAllDrives": "true",
        },
        headers=headers,
    )

    if meta.status_code != 200:
        return None

    info = meta.json()
    thumb = info.get("thumbnailLink")

    if thumb:
        url = re.sub(r"=s\d+(-[a-z0-9-]+)?$", f"=s{size}", thumb)
        resp = await _http().get(url, headers=headers)

        if resp.status_code in (401, 403):
            resp = await _http().get(url)

        if resp.status_code == 200:
            return resp.content

    if int(info.get("size") or 0) >= _MAX_ORIGINAL_BYTES:
        return None

    resp = await _http().get(
        f"{_API}/{file_id}",
        params={
            "alt": "media",
            "supportsAllDrives": "true",
        },
        headers=headers,
        timeout=120.0,
    )

    if resp.status_code != 200:
        return None

    return resp.content


async def download_file(
    file_id: str,
    dest_path: str | Path,
) -> bool:
    """Tải file gốc theo stream, tối đa 2 GiB.
    Trả về True nếu thành công, False nếu không tải được.

    Args:
        file_id: Mã định danh của tệp.
        dest_path: Đường dẫn của `dest`.
    """
    path = Path(dest_path)
    downloaded = 0
    completed = False

    try:
        headers = {"Authorization": f"Bearer {await _token()}"}
        # Kiểm tra dung lượng trước khi tải
        meta = await _http().get(
            f"{_API}/{file_id}",
            params={
                "fields": "size",
                "supportsAllDrives": "true",
            },
            headers=headers,
        )

        if meta.status_code != 200:
            return False

        size = int(meta.json().get("size") or 0)

        if size > _MAX_VIDEO_BYTES:
            return False

        # Tải file gốc theo từng chunk
        async with _http().stream(
            "GET",
            f"{_API}/{file_id}",
            params={
                "alt": "media",
                "supportsAllDrives": "true",
            },
            headers=headers,
            timeout=120.0,
        ) as resp:
            if resp.status_code != 200:
                return False

            async with await anyio.open_file(path, "wb") as output:
                async for chunk in resp.aiter_bytes(
                    chunk_size=_DOWNLOAD_CHUNK_SIZE,
                ):
                    downloaded += len(chunk)

                    if downloaded > _MAX_VIDEO_BYTES:
                        return False

                    await output.write(chunk)

        # Kiểm tra file tải xuống
        if downloaded == 0:
            return False

        if size and downloaded != size:
            return False

        completed = True

        return True

    except httpx.HTTPError, OSError, ValueError:
        return False

    finally:
        if not completed:
            await anyio.Path(path).unlink(missing_ok=True)

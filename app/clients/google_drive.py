"""Client Google Drive chỉ-đọc (service account) cho job gom mặt: lấy thumbnail ảnh."""

from __future__ import annotations

import asyncio
import json
import re

import httpx
from google.auth.transport.requests import Request
from google.oauth2 import service_account

from app.core.config import settings

_SCOPES = ["https://www.googleapis.com/auth/drive.readonly"]
_API = "https://www.googleapis.com/drive/v3/files"
_MAX_ORIGINAL_BYTES = 40 * 1024 * 1024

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

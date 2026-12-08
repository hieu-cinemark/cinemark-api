"""Bước A: quét ảnh chưa xử lý của một project -> lưu mặt."""

from __future__ import annotations

import asyncio

import cv2
import numpy as np

from app.clients import google_drive
from app.core.logging import get_logger
from app.repositories.d1 import media_faces as repo
from app.vision.faces import analyze_image

logger = get_logger(__name__)

_DOWNLOADS = 8


def _decode(data: bytes) -> np.ndarray | None:
    """Bytes JPEG/PNG -> ảnh BGR."""
    return cv2.imdecode(np.frombuffer(data, np.uint8), cv2.IMREAD_COLOR)


async def scan_project(project_id: str, limit: int) -> dict[str, int]:
    """Tải song song (8 file), xử lý tuần tự từng ảnh trong thread (model InsightFace dùng chung, không gọi song song)."""
    files = await repo.pending_files(project_id, limit)
    sem = asyncio.Semaphore(_DOWNLOADS)

    async def download(file: dict) -> tuple[dict, bytes | None]:
        """Tải một ảnh; lỗi mạng coi như không có ảnh, lượt sau thử lại."""
        async with sem:
            try:
                return file, await google_drive.fetch_image(file["id"])
            except Exception as exc:  # noqa: BLE001 - lượt sau thử lại
                logger.warning("media_faces_download_failed", file_id=file["id"], error=exc)

                return file, None

    stats = {
        "files": 0,
        "faces": 0,
        "skipped": 0,
    }

    downloads = []

    for item in files:
        downloads.append(download(item))

    for task in asyncio.as_completed(downloads):
        file, data = await task

        if data is None:
            stats["skipped"] += 1
            continue

        img = _decode(data)
        if img is None:
            faces = []
        else:
            faces = await asyncio.to_thread(analyze_image, img)

        if await repo.save_scan(project_id, file["id"], file.get("google_modified_at"), faces):
            stats["files"] += 1
            stats["faces"] += len(faces)

    return stats

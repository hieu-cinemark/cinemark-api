"""Bước A: quét ảnh chưa xử lý của một project -> lưu mặt."""

from __future__ import annotations

import asyncio
import tempfile
from dataclasses import replace
from pathlib import Path

import cv2
import numpy as np

from app.clients.connectors import google_drive
from app.clients.databases import lake
from app.core.logging import get_logger
from app.repositories.d1 import media_faces as repo
from app.vision.faces import analyze_image
from app.vision.faces.video import analyze_video

logger = get_logger(__name__)

_DOWNLOADS = 8


def _decode(data: bytes) -> np.ndarray | None:
    """Bytes JPEG/PNG -> ảnh BGR."""

    return cv2.imdecode(np.frombuffer(data, np.uint8), cv2.IMREAD_COLOR)


async def scan_project(project_id: str, limit: int) -> dict[str, int]:
    """Tải song song (8 file), xử lý tuần tự từng ảnh trong thread (model InsightFace dùng chung, không gọi song song).

    Args:
        project_id: Mã định danh của `project`.
        limit: Số mục tối đa cần lấy hoặc xử lý.
    """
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

    for task in asyncio.as_completed([download(f) for f in files]):
        file, data = await task

        if data is None:
            stats["skipped"] += 1
            continue

        img = _decode(data)
        faces = [] if img is None else await asyncio.to_thread(analyze_image, img)

        if await repo.save_scan(project_id, file["id"], file.get("google_modified_at"), faces):
            stats["files"] += 1
            stats["faces"] += len(faces)

    return stats


async def _upload_track_crop(
    sem: asyncio.Semaphore,
    project_id: str,
    file_id: str,
    modified_at: str | None,
    index: int,
    crop_jpeg: bytes,
) -> None:
    """Tải ảnh đại diện của một track lên R2 (giới hạn song song theo _DOWNLOADS)."""
    face_id = repo.scan_face_id(project_id, file_id, modified_at, "video", index)
    async with sem:
        await lake.put_object(f"frame/face-crops/{face_id}.jpg", crop_jpeg, "image/jpeg")


async def scan_videos(project_id: str, limit: int = 2) -> dict[str, int]:
    """Quét các video chưa xử lý của project.

    Args:
        project_id: Mã định danh của `project`.
        limit: Số mục tối đa cần lấy hoặc xử lý (mặc định `2`).
    """
    files = await repo.pending_files(project_id, limit, kind="video")
    upload_sem = asyncio.Semaphore(_DOWNLOADS)

    stats = {
        "files": 0,
        "faces": 0,
        "skipped": 0,
    }

    for file in files:
        with tempfile.NamedTemporaryFile(
            suffix=".mp4",
            delete=False,
        ) as tmp:
            tmp_path = Path(tmp.name)

        try:
            if not await google_drive.download_file(file["id"], tmp_path):
                stats["skipped"] += 1
                continue

            tracks = await asyncio.to_thread(analyze_video, str(tmp_path))
            faces = []
            modified_at = file.get("google_modified_at")

            if tracks:
                await asyncio.gather(
                    *(
                        _upload_track_crop(upload_sem, project_id, file["id"], modified_at, index, track.crop_jpeg)
                        for index, track in enumerate(tracks)
                    )
                )

            for track in tracks:
                faces.append(
                    replace(
                        track.best_face,
                        embedding=track.embedding,
                        t_start_ms=track.t_start_ms,
                        t_end_ms=track.t_end_ms,
                    )
                )

            if await repo.save_scan(
                project_id,
                file["id"],
                modified_at,
                faces,
                kind="video",
            ):
                stats["files"] += 1
                stats["faces"] += len(faces)
            else:
                stats["skipped"] += 1

        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "media_faces_video_scan_failed",
                file_id=file["id"],
                error=exc,
            )
            stats["skipped"] += 1

        finally:
            tmp_path.unlink(missing_ok=True)

    return stats

"""Chạy tay job gom mặt cho một project.

python -m scripts.jobs.media_faces_backfill --project <id> --limit 200 [--dry-run] [--cluster]
"""

from __future__ import annotations

import argparse
import asyncio

import cv2
import numpy as np

from app.clients.connectors import google_drive
from app.repositories.d1 import media_faces as repo
from app.services.media_faces import job
from app.vision.faces import analyze_image


async def dry_run(project_id: str, limit: int) -> None:
    """Chỉ tìm mặt, không ghi DB: in số ảnh, số mặt, số mặt core.

    Args:
        project_id: Mã định danh của `project`.
        limit: Số mục tối đa cần lấy hoặc xử lý.
    """
    files = await repo.pending_files(project_id, limit)
    total = 0
    core = 0

    for file in files:
        data = await google_drive.fetch_image(file["id"])

        if data is None:
            continue

        img = cv2.imdecode(np.frombuffer(data, np.uint8), cv2.IMREAD_COLOR)
        faces = analyze_image(img)
        total += len(faces)
        core += sum(1 for face in faces if face.is_core)

    print(f"files={len(files)} faces={total} core={core}")


async def main() -> None:
    """Đọc tham số và chạy."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--project", required=True)
    parser.add_argument("--limit", type=int, default=200)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--cluster", action="store_true")
    args = parser.parse_args()

    if args.dry_run:
        await dry_run(args.project, args.limit)

        return

    from app.services.media_faces.scan import scan_project

    print(await scan_project(args.project, args.limit))

    if args.cluster:
        print(await job.cluster_project(args.project))

    print(await job.assign_project(args.project))


if __name__ == "__main__":
    asyncio.run(main())

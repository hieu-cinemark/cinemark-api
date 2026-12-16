"""Ghép các bước: mỗi lượt quét + gán; mỗi đêm gom mặt lạ thành người mới."""

from __future__ import annotations

import numpy as np

from app.core.config import settings
from app.repositories.d1 import media_faces as repo
from app.services.media_faces.assign import best_person
from app.services.media_faces.cluster import cluster_faces, merge_groups
from app.services.media_faces.scan import scan_project, scan_videos
from app.vision.faces import FaceThresholds

TH = FaceThresholds()


async def assign_project(project_id: str) -> dict[str, int]:
    """Bước B: gán mặt chưa có người (và mặt đang 'suggest') vào người có sẵn: auto thì gán, suggest thì lưu để hỏi.

    Args:
        project_id: Mã định danh của `project`.
    """
    samples = await repo.person_samples(project_id)

    if not samples:
        return {"assigned": 0, "suggested": 0}

    faces = await repo.unassigned_faces(project_id, core_only=False)
    blocked = await repo.rejects(project_id)
    assigned = 0
    suggested = 0
    assignments: list[tuple[str, str, str, float]] = []
    clear_ids: list[str] = []

    for face in faces:
        face_id = face["id"]
        rejected = blocked.get(face_id, set())

        match = best_person(
            face["embedding"],
            bool(face["profile"]),
            samples,
            rejected,
            TH,
        )
        score = round(match.score, 4)

        if match.kind == "auto":
            assignments.append((face_id, match.person_id, "auto", score))
            assigned += 1
        elif match.kind == "suggest":
            assignments.append((face_id, match.person_id, "suggest", score))
            suggested += 1
        elif face["assign_source"] == "suggest":
            # Không còn khớp nữa (vd người đó bị bỏ/đổi mẫu): xoá gợi ý cũ
            clear_ids.append(face_id)

    if assignments or clear_ids:
        await repo.apply_assignments(assignments, clear_ids)

    if assigned:
        await repo.refresh_people_stats(project_id)

    return {"assigned": assigned, "suggested": suggested}


async def cluster_project(project_id: str) -> dict[str, int]:
    """Bước C: gom mặt core chưa có người thành người mới (chưa tên). Không tự gộp vào người đã có.

    Args:
        project_id: Mã định danh của `project`.
    """
    faces = await repo.unassigned_faces(project_id, core_only=True, only_null=True)

    if len(faces) < TH.min_cluster:
        return {"people": 0}

    vectors = []

    for face in faces:
        vectors.append(face["embedding"])

    embs = np.stack(vectors)
    groups = cluster_faces(embs, TH)
    groups = merge_groups(embs, groups, TH)

    for group in groups:
        face_ids = []

        for index in group:
            face_ids.append(faces[index]["id"])

        await repo.create_person(project_id, face_ids)

    if groups:
        await repo.refresh_people_stats(project_id)

    return {"people": len(groups)}


async def run_tick() -> dict[str, int]:
    """Mỗi lượt (10 phút): quét file mới rồi gán, cho mọi project có drive."""
    totals = {
        "files": 0,
        "faces": 0,
        "assigned": 0,
        "suggested": 0,
    }

    for project_id in await repo.active_projects():
        scanned = await scan_project(project_id, settings.media_faces_batch)
        video_scanned = await scan_videos(project_id, settings.media_faces_video_batch)
        totals["files"] += scanned["files"]
        totals["faces"] += scanned["faces"]
        totals["files"] += video_scanned["files"]
        totals["faces"] += video_scanned["faces"]

        if scanned["faces"] or video_scanned["faces"]:
            assigned = await assign_project(project_id)
            totals["assigned"] += assigned["assigned"]
            totals["suggested"] += assigned["suggested"]

    return totals


async def run_nightly() -> dict[str, int]:
    """Mỗi đêm: gom mặt lạ thành người mới, rồi gán lại các mặt không core vào người vừa tạo."""
    people = 0

    for project_id in await repo.active_projects():
        clustered = await cluster_project(project_id)
        people += clustered["people"]

        await assign_project(project_id)

    return {"people": people}

"""Đọc/ghi bảng gom mặt ở cinemark-db (database "app"). Job Python chỉ ghi kết quả tự động; mặt người dùng đã
sửa tay (assign_source='manual') không bao giờ bị ghi đè."""

from __future__ import annotations

import base64
import json
import uuid
from typing import Any

import numpy as np
from sqlalchemy import delete, func, or_, select, update

from app.repositories.d1.sql import d1_exec, d1_insert_many, json_values
from app.repositories.d1.tables import (
    frame_drives,
    frame_files,
    media_face_rejects,
    media_face_scans,
    media_faces,
    media_people,
)
from app.vision.faces.types import MODEL_VERSION, Face

DB = "app"


def pack(vec: np.ndarray) -> str:
    """Vector -> base64 float16 (1024 byte cho 512 chiều, ~1,4 KB khi base64)."""
    return base64.b64encode(vec.astype(np.float16).tobytes()).decode()


def unpack(text: str) -> np.ndarray:
    """base64 float16 -> vector float32 đã chuẩn hoá."""
    vec = np.frombuffer(base64.b64decode(text), dtype=np.float16).astype(np.float32)

    return vec / (np.linalg.norm(vec) + 1e-9)


async def active_projects() -> list[str]:
    """Các project có ít nhất một drive còn kết nối."""
    d = frame_drives.c
    stmt = (
        select(d.project_id)
        .distinct()
        .where(
            d.project_id.is_not(None),
            d.missing_at.is_(None),
        )
    )

    rows = await d1_exec(stmt, database=DB, timeout=30.0)

    return [row["project_id"] for row in rows or []]


async def pending_files(project_id: str, limit: int) -> list[dict[str, Any]]:
    """Ảnh của project chưa quét, hoặc đã đổi trên Drive, hoặc quét bằng model cũ."""
    f, d, s = frame_files.c, frame_drives.c, media_face_scans.c

    stmt = (
        select(f.id, f.google_modified_at)
        .select_from(frame_files.join(frame_drives, d.id == f.drive_id).outerjoin(media_face_scans, s.file_id == f.id))
        .where(
            d.project_id == project_id,
            d.missing_at.is_(None),
            f.kind == "image",
            or_(
                s.file_id.is_(None),
                s.model != MODEL_VERSION,
                func.ifnull(s.google_modified_at, "") != func.ifnull(f.google_modified_at, ""),
            ),
        )
        .limit(limit)
    )

    rows = await d1_exec(stmt, database=DB, timeout=30.0)

    return rows or []


async def save_scan(project_id: str, file_id: str, modified_at: str | None, faces: list[Face]) -> bool:
    """Thay toàn bộ mặt của một file bằng kết quả quét mới, rồi đánh dấu file đã quét."""
    deleted = await d1_exec(delete(media_faces).where(media_faces.c.file_id == file_id), database=DB)

    if deleted is None:
        return False

    rows = []

    for face in faces:
        bbox = []
        for value in face.bbox:
            bbox.append(round(value, 5))

        row = {
            "id": str(uuid.uuid4()),
            "file_id": file_id,
            "project_id": project_id,
            "bbox": json.dumps(bbox),
            "det_score": face.det_score,
            "blur": face.blur,
            "yaw": face.yaw,
            "pitch": face.pitch,
            "profile": int(face.profile),
            "quality": face.quality,
            "is_core": int(face.is_core),
            "embedding": pack(face.embedding),
        }
        rows.append(row)

    ok = await d1_insert_many(media_faces, rows, database=DB)

    if not ok:
        return False

    scan = {
        "file_id": file_id,
        "google_modified_at": modified_at,
        "model": MODEL_VERSION,
        "face_count": len(faces),
    }

    return await d1_insert_many(media_face_scans, [scan], conflict=["file_id"], database=DB)


async def person_samples(project_id: str, per_person: int = 30) -> dict[str, np.ndarray]:
    """Mặt mẫu của từng người: tối đa per_person mặt core có quality cao nhất. Không tải hết vector của project."""
    m = media_faces.c

    rank = (
        func.row_number()
        .over(
            partition_by=m.person_id,
            order_by=m.quality.desc(),
        )
        .label("rn")
    )
    inner = (
        select(m.person_id, m.embedding, rank)
        .where(
            m.project_id == project_id,
            m.person_id.is_not(None),
            m.assign_source.is_distinct_from("suggest"),
            m.is_core == 1,
        )
        .subquery()
    )
    stmt = select(inner.c.person_id, inner.c.embedding).where(inner.c.rn <= per_person)

    rows = await d1_exec(stmt, database=DB, timeout=30.0)

    grouped: dict[str, list[np.ndarray]] = {}

    for row in rows or []:
        person_id = row["person_id"]

        if person_id not in grouped:
            grouped[person_id] = []

        grouped[person_id].append(unpack(row["embedding"]))

    result: dict[str, np.ndarray] = {}

    for person_id, vecs in grouped.items():
        result[person_id] = np.stack(vecs)

    return result


async def unassigned_faces(project_id: str, core_only: bool, only_null: bool = False) -> list[dict[str, Any]]:
    """
    Mặt cần xét gán (kèm vector đã giải mã): id, profile, embedding, assign_source.
    Mặc định gồm cả mặt đang 'suggest' để đánh giá lại (có thể nâng lên auto); only_null=True chỉ lấy mặt chưa có người.
    """
    m = media_faces.c

    stmt = select(m.id, m.profile, m.embedding, m.assign_source).where(m.project_id == project_id)

    if only_null:
        stmt = stmt.where(m.person_id.is_(None))
    else:
        stmt = stmt.where(
            or_(
                m.person_id.is_(None),
                m.assign_source == "suggest",
            )
        )

    if core_only:
        stmt = stmt.where(m.is_core == 1)

    rows = await d1_exec(stmt, database=DB, timeout=30.0)

    faces = []

    for row in rows or []:
        faces.append(
            {
                "id": row["id"],
                "profile": row["profile"],
                "embedding": unpack(row["embedding"]),
                "assign_source": row["assign_source"],
            }
        )

    return faces


async def rejects(project_id: str) -> dict[str, set[str]]:
    """face_id -> các person_id người dùng đã bảo "không phải người này"."""
    r, p = media_face_rejects.c, media_people.c

    stmt = (
        select(r.face_id, r.person_id)
        .select_from(media_face_rejects.join(media_people, p.id == r.person_id))
        .where(p.project_id == project_id)
    )

    rows = await d1_exec(stmt, database=DB, timeout=30.0)

    result: dict[str, set[str]] = {}

    for row in rows or []:
        face_id = row["face_id"]

        if face_id not in result:
            result[face_id] = set()

        result[face_id].add(row["person_id"])

    return result


async def set_person(face_ids: list[str], person_id: str | None, source: str, score: float | None) -> None:
    """Gán mặt cho người. Không đụng mặt đã sửa tay."""
    if not face_ids:
        return

    m = media_faces.c

    stmt = (
        update(media_faces)
        .where(
            m.id.in_(json_values(face_ids)),
            m.assign_source.is_distinct_from("manual"),
        )
        .values(
            person_id=person_id,
            assign_source=source,
            assign_score=score,
        )
    )

    await d1_exec(stmt, database=DB)


async def clear_suggest(face_ids: list[str]) -> None:
    """Bỏ gợi ý cũ của các mặt (person_id NULL, assign_source NULL). Chỉ đụng mặt đang 'suggest'."""
    if not face_ids:
        return

    m = media_faces.c

    stmt = (
        update(media_faces)
        .where(
            m.id.in_(json_values(face_ids)),
            m.assign_source == "suggest",
        )
        .values(
            person_id=None,
            assign_source=None,
            assign_score=None,
        )
    )

    await d1_exec(stmt, database=DB)


async def create_person(project_id: str, face_ids: list[str]) -> str:
    """Tạo một người chưa có tên từ một nhóm mặt, trả id."""
    person_id = str(uuid.uuid4())

    person = {
        "id": person_id,
        "project_id": project_id,
        "face_count": len(face_ids),
    }

    await d1_insert_many(media_people, [person], database=DB)
    await set_person(face_ids, person_id, "cluster", None)

    return person_id


async def refresh_people_stats(project_id: str) -> None:
    """Cập nhật face_count và ảnh đại diện (mặt core quality cao nhất), không tính mặt 'suggest', cho mọi người của project."""
    m = media_faces.c
    p = media_people.c

    count_faces = (
        select(func.count())
        .select_from(media_faces)
        .where(
            m.person_id == p.id,
            m.assign_source.is_distinct_from("suggest"),
        )
        .scalar_subquery()
    )
    best_face = (
        select(m.id)
        .where(
            m.person_id == p.id,
            m.assign_source.is_distinct_from("suggest"),
            m.is_core == 1,
        )
        .order_by(m.quality.desc())
        .limit(1)
        .scalar_subquery()
    )

    stmt = (
        update(media_people)
        .where(p.project_id == project_id)
        .values(
            face_count=count_faces,
            cover_face_id=func.coalesce(p.cover_face_id, best_face),
            updated_at=func.datetime("now"),
        )
    )

    await d1_exec(stmt, database=DB, timeout=30.0)

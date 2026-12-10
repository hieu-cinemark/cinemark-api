"""Test gom mặt: không cần mạng, không cần model."""

from __future__ import annotations

import numpy as np

from app.repositories.d1.media_faces import pack, unpack
from app.services.media_faces.cluster import cluster_faces, linked, merge_groups
from app.vision.faces.types import FaceThresholds

TH = FaceThresholds()


def _unit(vec: np.ndarray) -> np.ndarray:
    """Chuẩn hoá về độ dài 1."""
    return vec / np.linalg.norm(vec)


def _group(center: np.ndarray, size: int, rng: np.random.Generator) -> np.ndarray:
    """Một nhóm mặt quanh một tâm, nhiễu nhỏ."""
    rows = []

    for _ in range(size):
        noise = rng.normal(0, 0.02, center.shape)
        rows.append(_unit(center + noise))

    return np.stack(rows)


def _three_centers() -> list[np.ndarray]:
    """Ba tâm vuông góc nhau (rất xa nhau)."""
    centers = []

    for axis in range(3):
        vec = np.zeros(512)
        vec[axis] = 1.0
        centers.append(vec)

    return centers


def test_pack_unpack_roundtrip():
    rng = np.random.default_rng(0)
    vec = _unit(rng.normal(size=512)).astype(np.float32)

    back = unpack(pack(vec))

    assert back.shape == (512,)
    assert abs(float(np.linalg.norm(back)) - 1.0) < 1e-4
    assert float(np.dot(vec, back)) > 0.999


def test_cluster_faces_three_groups():
    rng = np.random.default_rng(1)
    parts = []

    for center in _three_centers():
        parts.append(_group(center, 5, rng))

    embs = np.vstack(parts)

    groups = cluster_faces(embs, TH)

    assert len(groups) == 3

    for group in groups:
        assert len(group) == 5
        # Mỗi nhóm phải nằm trọn trong một khối 5 dòng liên tiếp.
        assert len({index // 5 for index in group}) == 1


def test_cluster_faces_too_few():
    embs = np.stack([_unit(np.ones(512)), _unit(np.arange(512) + 1.0)])

    assert cluster_faces(embs, TH) == []


def test_linked_same_person():
    rng = np.random.default_rng(2)
    center = _three_centers()[0]
    a = _group(center, 5, rng)
    b = _group(center, 5, rng)

    assert linked(a, b, TH.merge, TH.assign) is True


def test_linked_different_people():
    rng = np.random.default_rng(3)
    centers = _three_centers()
    a = _group(centers[0], 5, rng)
    b = _group(centers[1], 5, rng)

    assert linked(a, b, TH.merge, TH.assign) is False


def test_merge_groups_merges_split_person():
    rng = np.random.default_rng(4)
    centers = _three_centers()
    embs = np.vstack(
        [
            _group(centers[0], 4, rng),
            _group(centers[0], 4, rng),
            _group(centers[1], 4, rng),
        ]
    )
    groups = [[0, 1, 2, 3], [4, 5, 6, 7], [8, 9, 10, 11]]

    merged = merge_groups(embs, groups, TH)

    sizes = sorted(len(group) for group in merged)

    assert sizes == [4, 8]

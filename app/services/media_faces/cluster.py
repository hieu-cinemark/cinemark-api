"""Gom các mặt core chưa có người thành nhóm (HDBSCAN), gộp nhóm theo liên kết nhiều cặp chứ không theo tâm."""

from __future__ import annotations

import numpy as np
from sklearn.cluster import HDBSCAN

from app.vision.faces import FaceThresholds


def cluster_faces(embs: np.ndarray, th: FaceThresholds) -> list[list[int]]:
    """Trả các nhóm (danh sách chỉ số dòng). Mặt nhiễu (-1) không vào nhóm nào."""

    if len(embs) < th.min_cluster:
        return []

    # min_cluster_size: số mặt tối thiểu trong một nhóm.
    # min_samples: số mặt lân cận tối thiểu để một mặt là điểm lõi; dùng cùng giá trị với min_cluster_size.
    clusterer = HDBSCAN(
        metric="euclidean",
        min_cluster_size=th.min_cluster,
        min_samples=th.min_cluster,
        cluster_selection_method="eom",
    )
    labels = clusterer.fit_predict(embs)

    groups: dict[int, list[int]] = {}

    for idx, label in enumerate(labels):
        if label == -1:
            continue

        key = int(label)

        if key not in groups:
            groups[key] = []

        groups[key].append(idx)

    return list(groups.values())


def linked(a: np.ndarray, b: np.ndarray, merge: float, assign: float, k: int = 5) -> bool:
    """Hai nhóm là cùng người khi: trung bình k cặp giống nhất >= merge VÀ ít nhất nửa số mặt mỗi bên
    có mặt giống nó ở bên kia >= assign. Không gộp theo tâm nhóm (lượt thử v2 bị gộp dây chuyền 15 nhóm)."""
    # Ma trận cosine giữa mọi cặp (vector đã chuẩn hoá): dòng = mặt của a, cột = mặt của b.
    sims = a @ b.T

    k = min(k, sims.size)
    sorted_sims = np.sort(sims, axis=None)
    top_mean = float(sorted_sims[-k:].mean())

    if top_mean < merge:
        return False

    # Với mỗi mặt: độ giống cao nhất với một mặt của nhóm kia; đếm tỉ lệ mặt đạt ngưỡng assign.
    a_best = sims.max(axis=1)
    b_best = sims.max(axis=0)
    a_ratio = float((a_best >= assign).mean())
    b_ratio = float((b_best >= assign).mean())

    if a_ratio < 0.5:
        return False

    return b_ratio >= 0.5


def merge_groups(embs: np.ndarray, groups: list[list[int]], th: FaceThresholds) -> list[list[int]]:
    """Gộp các nhóm thực chất là cùng một người (HDBSCAN hay tách một người thành nhiều nhóm).
    Lặp: tìm một cặp nhóm liên kết với nhau thì gộp, đến khi không còn cặp nào gộp được."""
    merged = []

    for group in groups:
        merged.append(list(group))

    changed = True

    while changed:
        changed = False

        for i in range(len(merged)):
            for j in range(i + 1, len(merged)):
                emb_a = embs[merged[i]]
                emb_b = embs[merged[j]]

                if not linked(emb_a, emb_b, th.merge, th.assign):
                    continue

                # Gộp nhóm j vào nhóm i rồi quét lại từ đầu vì danh sách đã đổi.
                merged[i] = merged[i] + merged[j]
                merged.pop(j)
                changed = True
                break

            if changed:
                break

    return merged

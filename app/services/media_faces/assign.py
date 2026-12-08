"""Quyết định một mặt thuộc người nào: so với mặt mẫu của từng người, cần vượt ngưỡng và hơn người thứ hai."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from app.vision.faces.types import FaceThresholds


@dataclass
class Match:
    """
    Kết quả so một mặt. kind: auto (tự động gán), suggest (hỏi người dùng), none (không gán).
    """

    person_id: str | None
    score: float
    kind: str


def person_score(emb: np.ndarray, samples: np.ndarray, k: int = 3) -> float:
    """
    Trung bình k cosine cao nhất giữa mặt và các mặt mẫu của một người (ổn định so với tâm nhóm)
    """
    sims = []

    for sample in samples:
        # Hai vector đã chuẩn hoá nên tích vô hướng chính là cosine.
        # np.dot nhanh hơn vòng lặp tay qua 512 chiều khoảng trăm lần.
        similarity = float(np.dot(emb, sample))
        sims.append(similarity)

    sims.sort(reverse=True)
    top = sims[:k]

    return float(np.mean(top))


def best_person(
    emb: np.ndarray,
    profile: bool,
    samples: dict[str, np.ndarray],
    rejected: set[str],
    th: FaceThresholds,
) -> Match:
    """
    Người khớp nhất cho một mặt, bỏ qua những người đã bị đánh dấu "không phải".
    """
    # Mỗi phần tử là (điểm, id người): điểm đứng trước để sắp xếp theo điểm
    scores = []

    for person_id, vecs in samples.items():
        if person_id in rejected:
            continue

        if len(vecs) == 0:
            continue

        score = person_score(emb, vecs)
        scores.append((score, person_id))

    if len(scores) == 0:
        return Match(
            person_id=None,
            score=0.0,
            kind="none",
        )

    scores.sort(reverse=True)

    # Người đứng đầu
    best, person_id = scores[0]

    # Điểm của người đứng thứ hai (không có thì coi như -1)
    if len(scores) > 1:
        second = scores[1][0]
    else:
        second = -1.0

    margin = best - second

    # Mặt nghiêng khó nhận hơn nên dùng ngưỡng riêng (cao hơn)
    if profile:
        threshold = th.assign_profile
    else:
        threshold = th.assign

    if best >= threshold and margin >= th.margin:
        return Match(
            person_id=person_id,
            score=best,
            kind="auto",
        )

    if best >= th.suggest:
        return Match(
            person_id=person_id,
            score=best,
            kind="suggest",
        )

    return Match(
        person_id=None,
        score=best,
        kind="none",
    )

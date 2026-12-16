"""Dấu hiệu B: nhiều tài khoản đăng bình luận chê gần như giống nhau trong thời gian ngắn.

Gom chặt (docs mục 2.4 B): trùng chữ sau chuẩn hoá trước (rẻ), rồi nối các cặp có cosine >= SIM (embedding e5, đã chuẩn hoá)
bằng union-find. Mỗi cụm đo số bình luận, số tài khoản khác nhau, số bài, nền tảng, độ dồn (% bình luận nằm trong 2 giờ dày
nhất) và độ giống trung bình. Cụm "mạnh": >= STRONG_ACCOUNTS tài khoản, >= STRONG_BURST trong 2 giờ, giống trung bình >= SIM.
300 người chê "kịch bản dở" rải cả tuần là phản hồi tự nhiên; 40 tài khoản đăng gần như y hệt một câu trong 2 giờ mới là tín hiệu.
"""

from __future__ import annotations

import re
import unicodedata
from datetime import UTC, datetime, timedelta
from typing import Any

import numpy as np

from app.core.time import vn_hour
from app.services.attack.signals import Signal, mask_name

SIM = 0.92
MIN_SIZE = 5
BURST_WINDOW = timedelta(hours=2)
STRONG_ACCOUNTS = 15
STRONG_BURST = 0.7
# Quá chừng này câu thì chỉ gom trùng chữ (ma trận cosine n x n quá lớn).
MAX_VECTOR_ROWS = 5000


def normalize(text: str | None) -> str:
    """Chữ thường, bỏ dấu, bỏ @tag/link/emoji/dấu câu - để bắt câu chép lại y hệt. Trả về chuỗi đã chuẩn hoá.

    Args:
        text: Văn bản đầu vào.
    """
    value = re.sub(r"@\S+|https?://\S+", " ", text or "")
    value = unicodedata.normalize("NFD", value).replace("đ", "d").replace("Đ", "d")
    kept_chars = []

    for char in value:
        if unicodedata.category(char) != "Mn":
            kept_chars.append(char)
    value = "".join(kept_chars).lower()

    return " ".join(re.sub(r"[^\w\s]", " ", value).split())


def _burst(times: list[datetime]) -> tuple[float, datetime, datetime]:
    """(tỷ lệ trong cửa sổ BURST_WINDOW dày nhất, đầu cửa sổ, cuối cửa sổ)."""
    times = sorted(times)
    best_count = 0
    best_start = 0
    window_start = 0

    for index in range(len(times)):
        while times[index] - times[window_start] > BURST_WINDOW:
            window_start += 1
        count = index - window_start + 1

        if count > best_count:
            best_count = count
            best_start = window_start
    start = times[best_start]

    return best_count / len(times), start, start + BURST_WINDOW


def _group_rows(rows: list[dict[str, Any]], vectors: np.ndarray | None, sim: float) -> tuple[list[list[int]], Any]:
    """Gom các dòng bình luận bằng union-find: trùng chữ sau chuẩn hoá, rồi cặp có cosine >= sim (nếu có vectors).
    Trả về (danh sách nhóm, mỗi nhóm là list chỉ số dòng; ma trận cosine hoặc None khi không dùng vectors)."""
    row_count = len(rows)
    parent = list(range(row_count))

    def find(index: int) -> int:
        """Tìm gốc nhóm của một dòng (có nén đường đi). Trả về chỉ số dòng gốc."""

        while parent[index] != index:
            parent[index] = parent[parent[index]]
            index = parent[index]

        return index

    first_with_text: dict[str, int] = {}

    for index, row in enumerate(rows):
        key = normalize(row.get("message"))

        if len(key) >= 8:  # câu quá ngắn ("dở", "chán") trùng nhau là chuyện thường
            parent[find(index)] = find(first_with_text.setdefault(key, index))

    sims = None

    if vectors is not None and 0 < row_count <= MAX_VECTOR_ROWS:
        sims = vectors @ vectors.T

        for left, right in zip(*np.where(np.triu(sims, 1) >= sim), strict=True):
            parent[find(int(left))] = find(int(right))

    groups: dict[int, list[int]] = {}

    for index in range(row_count):
        groups.setdefault(find(index), []).append(index)

    return list(groups.values()), sims


def _build_cluster(members: list[int], rows: list[dict[str, Any]], sims: Any, sim: float) -> dict[str, Any]:
    """Dựng số đo và bằng chứng của một cụm (size, tài khoản, bài, nền tảng, độ dồn, độ giống, cờ mạnh). Trả về dict."""
    items = []

    for member in members:
        items.append(rows[member])

    accounts = set()
    post_ids = set()
    platforms = set()
    times = []

    for item in items:
        accounts.add(item.get("author_id") or item.get("author_name") or item["id"])
        post_ids.add(item["post_id"])
        platforms.add(item.get("platform") or "")

        if item.get("posted_at"):
            times.append(datetime.fromisoformat(item["posted_at"]))
    platforms.discard("")

    if times:
        burst, start, end = _burst(times)
    else:
        burst, start, end = 0.0, None, None

    if sims is not None:
        block = sims[np.ix_(members, members)]
        mean_sim = float((block.sum() - len(members)) / max(1, len(members) * (len(members) - 1)))
    else:
        mean_sim = 1.0  # chỉ có trùng chữ
    strong = len(accounts) >= STRONG_ACCOUNTS and burst >= STRONG_BURST and mean_sim >= sim

    member_ids = []

    for member in members:
        member_ids.append(rows[member]["id"])  # để dấu hiệu C/D tra ngược lại dòng bình luận

    window = None

    if start:
        window = (start.astimezone(UTC).isoformat(), end.astimezone(UTC).isoformat())

    evidence = []

    for item in sorted(items, key=lambda row: row.get("posted_at") or "")[:10]:
        evidence.append(
            {
                "comment_id": item["id"],
                "author": mask_name(item.get("author_name")),
                "platform": item.get("platform"),
                "post_url": item.get("post_url"),
                "posted_at": item.get("posted_at"),
                "text": (item.get("message") or "")[:300],
                "likes": item.get("likes") or 0,
            }
        )

    return {
        "size": len(items),
        "member_ids": member_ids,
        "accounts": len(accounts),
        "posts": len(post_ids),
        "platforms": sorted(platforms),
        "burst": round(burst, 2),
        "mean_sim": round(mean_sim, 3),
        "strong": strong,
        "window": window,
        "sample": items[0].get("message") or "",
        "evidence": evidence,
    }


def similar_clusters(
    rows: list[dict[str, Any]], vectors: np.ndarray | None, *, sim: float = SIM
) -> list[dict[str, Any]]:
    """rows: [{"id","author_id","author_name","post_id","post_url","platform","posted_at","message","likes"}].
    vectors: (n, d) cùng thứ tự rows (dòng thiếu embedding là vector 0), hoặc None = chỉ gom trùng chữ.
    Trả về list cụm có từ MIN_SIZE bình luận, cụm nhiều tài khoản nhất đứng đầu."""
    groups, sims = _group_rows(rows, vectors, sim)
    clusters = []

    for members in groups:
        if len(members) < MIN_SIZE:
            continue
        clusters.append(_build_cluster(members, rows, sims, sim))

    return sorted(clusters, key=lambda cluster: (-cluster["accounts"], -cluster["size"]))


def similar_signal(
    rows: list[dict[str, Any]], vectors: np.ndarray | None, clusters: list[dict[str, Any]] | None = None
) -> Signal:
    """Dấu hiệu B từ các cụm bình luận giống nhau. `clusters`: cụm đã tính sẵn (C/D dùng chung); None thì tự tính.
    Trả về Signal (fired=False khi không có cụm nào)."""

    if clusters is None:
        clusters = similar_clusters(rows, vectors)

    if not clusters:
        return Signal(key="similar", fired=False, strong=False, score=0.0, detail={"comments": len(rows)})
    top = clusters[0]
    strong_clusters = []

    for cluster in clusters:
        if cluster["strong"]:
            strong_clusters.append(cluster)

    if strong_clusters:
        lead = strong_clusters[0]
    else:
        lead = top
    window = None

    if lead["window"]:
        window = (
            vn_hour(datetime.fromisoformat(lead["window"][0])),
            vn_hour(datetime.fromisoformat(lead["window"][1])),
        )
    cluster_summaries = []

    for cluster in clusters[:5]:
        summary = {}

        for key, value in cluster.items():
            if key not in ("evidence", "member_ids"):
                summary[key] = value
        cluster_summaries.append(summary)

    return Signal(
        key="similar",
        fired=True,
        strong=bool(strong_clusters),
        score=float(lead["accounts"]),
        window=window,
        evidence=lead["evidence"],
        detail={
            "comments": len(rows),
            "clusters": cluster_summaries,
        },
    )

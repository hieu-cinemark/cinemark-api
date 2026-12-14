"""summarize_clusters.main: một nhóm lỗi không làm mất cả phim; quá nửa lỗi thì dừng; công tắc AI tắt thì nổi lên."""

from __future__ import annotations

import argparse
import json

import pytest

from scripts.clusters import summarize_clusters

GOOD = '{"tom_tat": "x", "khen": [], "che": [], "trich_dan": []}'


def _prepare(monkeypatch, tmp_path, cluster_count: int) -> argparse.Namespace:
    """Tạo dữ liệu giả: mỗi cụm đủ MIN_SUMMARY_COMMENTS bình luận."""
    names = []
    members = {}
    details = {}

    for index in range(cluster_count):
        ids = [f"c{index}_{n}" for n in range(summarize_clusters.MIN_SUMMARY_COMMENTS)]
        names.append({"cluster": index, "name": f"n{index}", "description": "d", "kind": "y_kien"})
        members[str(index)] = ids

        for comment_id in ids:
            details[comment_id] = {"likes": 1, "text": "hay", "sentiment": "positive"}

    files = {"names": names, "members": members, "details": details}

    for key, value in files.items():
        (tmp_path / f"m.{key}.json").write_text(json.dumps(value), encoding="utf-8")

    monkeypatch.setattr(summarize_clusters, "OUT_DIR", tmp_path)

    return argparse.Namespace(movie_id="m", title="Phim")


def _fake_llm(fail_markers: list[str], error: Exception):
    async def fake(**kwargs):
        for marker in fail_markers:
            if marker in kwargs["user_prompt"]:
                raise error

        return GOOD

    return fake


async def test_one_failing_group_keeps_film(monkeypatch, tmp_path) -> None:
    args = _prepare(monkeypatch, tmp_path, 3)
    monkeypatch.setattr(summarize_clusters, "call_llm", _fake_llm(["Nhóm: n1 "], RuntimeError("boom")))

    await summarize_clusters.main(args)

    groups = json.loads((tmp_path / "m.final.json").read_text(encoding="utf-8"))
    by_name = {group["name"]: group for group in groups}

    assert by_name["n1"]["summary"] is None
    assert by_name["n0"]["summary"] is not None
    assert by_name["n2"]["summary"] is not None


async def test_majority_failing_raises(monkeypatch, tmp_path) -> None:
    args = _prepare(monkeypatch, tmp_path, 3)
    monkeypatch.setattr(summarize_clusters, "call_llm", _fake_llm(["Nhóm: n0 ", "Nhóm: n1 "], ValueError("boom")))

    with pytest.raises(RuntimeError, match="cluster_summaries_failed"):
        await summarize_clusters.main(args)

    assert not (tmp_path / "m.final.json").exists()


async def test_ai_disabled_propagates(monkeypatch, tmp_path) -> None:
    args = _prepare(monkeypatch, tmp_path, 3)
    monkeypatch.setattr(
        summarize_clusters, "call_llm", _fake_llm(["Nhóm: n0 "], RuntimeError("ai_temporarily_disabled"))
    )

    with pytest.raises(RuntimeError, match="ai_temporarily_disabled"):
        await summarize_clusters.main(args)

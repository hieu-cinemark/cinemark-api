"""Test scripts/jobs/negative_comment_label.py: chọn đúng bình luận, ghi đúng mã, dry-run không ghi, đổi nhãn model -> mã DB."""

import argparse
import asyncio
import json
from typing import Any

import pytest

from scripts.jobs import negative_comment_label as job


class _FakeModel:
    """Model giả: trả lần lượt film, crew, argument... theo thứ tự câu."""

    def __init__(self, batch_size: int = 64) -> None:
        self.batch_size = batch_size

    def predict(self, texts: list[str]) -> list[str]:
        cycle = ["film", "crew", "argument"]
        out = []
        for index in range(len(texts)):
            out.append(cycle[index % 3])
        return out


def _rows() -> list[dict[str, Any]]:
    return [
        {"id": "c1", "message": "Phim như c á", "scraped_at": "s3"},
        {"id": "c2", "message": "Diễn viên này diễn chán quá", "scraped_at": "s2"},
        {"id": "c3", "message": "M bị ngu à ?", "scraped_at": "s1"},
    ]


def _patch(monkeypatch, pages, saved, queries):
    async def fake_exec(stmt, **_kwargs):
        queries.append(str(stmt))
        return pages.pop(0)

    async def fake_query(sql, params=None, **_kwargs):
        saved.append(json.loads(params[0]))
        return []

    async def no_sleep(_seconds):
        return None

    monkeypatch.setattr(job, "NegativeTargetModel", _FakeModel)
    monkeypatch.setattr(job, "d1_exec", fake_exec)
    monkeypatch.setattr(job, "d1_query", fake_query)
    monkeypatch.setattr(job.asyncio, "sleep", no_sleep)


def test_labels_negative_comments_and_saves_db_codes(monkeypatch):
    pages = [_rows(), []]
    saved: list[list[dict[str, Any]]] = []
    queries: list[str] = []
    _patch(monkeypatch, pages, saved, queries)

    args = argparse.Namespace(days=3, limit=None, dry_run=False)
    asyncio.run(job.run(args))

    assert saved == [
        [
            {"id": "c1", "t": "film"},
            {"id": "c2", "t": "crew"},
            {"id": "c3", "t": "argument"},
        ]
    ]
    # Chỉ bình luận tiêu cực, chưa có nhãn, trong cửa sổ thời gian.
    assert "c.sentiment = 'negative'" in queries[0]
    assert "c.negative_target IS NULL" in queries[0]
    assert "scraped_at >=" in queries[0]


def test_dry_run_does_not_save(monkeypatch):
    pages = [_rows(), []]
    saved: list[list[dict[str, Any]]] = []
    queries: list[str] = []
    _patch(monkeypatch, pages, saved, queries)

    args = argparse.Namespace(days=3, limit=None, dry_run=True)
    asyncio.run(job.run(args))

    assert saved == []


def test_predict_maps_model_labels_to_db_codes():
    """predict thật: số lớp -> id2label ("Phim") -> TO_DB ("film"), không cần tải model."""

    # CI không cài torch (chỉ máy chạy model có) nên bỏ qua khi thiếu.
    torch = pytest.importorskip("torch")

    class _Config:
        def __init__(self) -> None:
            self.id2label = {0: "Phim", 1: "Người làm phim", 2: "Cãi nhau"}

    class _Output:
        def __init__(self, logits):
            self.logits = logits

    class _Model:
        config = _Config()

        def __call__(self, **_kwargs):
            # 3 câu: lớp cao nhất lần lượt là 2, 0, 1.
            return _Output(torch.tensor([[0.0, 0.1, 0.9], [0.8, 0.1, 0.1], [0.1, 0.7, 0.2]]))

    class _Encoded(dict):
        def to(self, _device):
            return self

    model = job.NegativeTargetModel.__new__(job.NegativeTargetModel)
    model._torch = torch
    model.device = "cpu"
    model.batch_size = 64
    model.tokenizer = lambda texts, **_kwargs: _Encoded()
    model.model = _Model()

    assert model.predict(["a", "b", "c"]) == ["argument", "film", "crew"]

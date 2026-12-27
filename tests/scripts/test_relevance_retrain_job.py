"""scripts/jobs/relevance_retrain.py: thiếu dữ liệu extra thì bỏ qua huấn luyện, trừ khi có --allow-no-extra."""

from __future__ import annotations

import subprocess

import pytest

from scripts.jobs import relevance_retrain

MOVIES = {"m1": {"id": "m1", "title": "Phim Một"}}
VALID = '{"id": "1", "movie_id": "m1", "text": "bài hay", "label": "related"}\n'


@pytest.fixture
def calls(monkeypatch: pytest.MonkeyPatch) -> list[list[str]]:
    seen: list[list[str]] = []

    def fake_run(cmd, **kwargs):
        seen.append(cmd)

        return subprocess.CompletedProcess(cmd, 0)

    async def fake_movies():
        return MOVIES

    monkeypatch.setattr(relevance_retrain.subprocess, "run", fake_run)
    monkeypatch.setattr(relevance_retrain, "tracked_movies", fake_movies)

    return seen


def test_skips_when_extra_dir_missing(tmp_path, calls) -> None:
    assert relevance_retrain.main(["--extra-dir", str(tmp_path / "khong_co")]) == 0
    assert calls == []


def test_skips_when_extra_dir_empty(tmp_path, calls) -> None:
    (tmp_path / "rong.jsonl").write_text("", encoding="utf-8")

    assert relevance_retrain.main(["--extra-dir", str(tmp_path)]) == 0
    assert calls == []


def test_trains_when_extra_present(tmp_path, calls) -> None:
    (tmp_path / "hand.jsonl").write_text(VALID, encoding="utf-8")

    assert relevance_retrain.main(["--extra-dir", str(tmp_path)]) == 0
    assert len(calls) == 1
    assert str(tmp_path) in calls[0]


def test_allow_no_extra_trains_anyway(tmp_path, calls) -> None:
    assert relevance_retrain.main(["--extra-dir", str(tmp_path / "khong_co"), "--allow-no-extra"]) == 0
    assert len(calls) == 1


def test_skips_when_file_has_no_valid_rows(tmp_path, calls) -> None:
    rows = [
        '{"id": "1", "movie_id": "khong_co", "text": "bài", "label": "related"}',  # phim không còn trong bảng movies
        '{"id": "2", "movie_id": "m1", "text": "bài", "label": "uncertain"}',  # nhãn lạ
        '{"id": "3", "movie_id": "m1", "text": "   ", "label": "related"}',  # nội dung trống
        '{"movie_id": "m1", "text": "bài", "label": "related"}',  # thiếu id
    ]
    (tmp_path / "rac.jsonl").write_text("\n".join(rows) + "\n", encoding="utf-8")

    assert relevance_retrain.count_valid_extra(tmp_path, MOVIES) == 0
    assert relevance_retrain.main(["--extra-dir", str(tmp_path)]) == 0
    assert calls == []


def test_count_valid_extra_counts_only_valid_rows(tmp_path) -> None:
    (tmp_path / "a.jsonl").write_text(
        VALID + '{"id": "2", "movie_id": "x", "text": "t", "label": "related"}\n', encoding="utf-8"
    )

    assert relevance_retrain.count_valid_extra(tmp_path, MOVIES) == 1

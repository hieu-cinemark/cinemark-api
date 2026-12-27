"""Kiểm tra ngữ cảnh phim (film_text) và cổng kiểm duyệt retrain ViSoBERT độ liên quan."""

from __future__ import annotations

import argparse
import asyncio
import random

import pytest

from app.ai.tasks.posts import post_relevance
from app.core.config import settings
from app.ml import visobert_relevance
from app.ml.visobert_relevance import film_text, sequel_number
from scripts.ml.visobert_relevance_finetune import build_cross, compute_eval_metrics, should_promote

SAMPLE_MOVIE = {
    "title": "Chị Chị Em Em 3",
    "director": "Nguyễn Quang Dũng",
    "cast": '["Ngọc Trinh", "Lê Khanh", "Ngọc Trinh"]',
    "released_at": "2026-12-05T00:00:00",
    "keywords": ["CCEE3", "#chichiemem3", "Chị Chị Em Em 3"],
}


def test_film_text_exact_format_for_sample_movie() -> None:
    # Từ khoá bài ("ccee3") trùng "CCEE3" của phim không phân biệt hoa thường; tên phim bị loại; diễn viên bỏ trùng.
    assert film_text(SAMPLE_MOVIE, "ccee3", "2026-11-28T10:00:00+00:00") == (
        "Phim: Chị Chị Em Em 3 | phần 3 | từ khoá: ccee3, #chichiemem3 | đạo diễn: Nguyễn Quang Dũng"
        " | diễn viên: Ngọc Trinh, Lê Khanh | khởi chiếu: 2026-12-05 | bài đăng 7 ngày trước khởi chiếu"
    )


def test_film_text_posted_after_release_and_clamped() -> None:
    assert film_text(SAMPLE_MOVIE, None, "2026-12-08").endswith(
        "khởi chiếu: 2026-12-05 | bài đăng 3 ngày sau khởi chiếu"
    )
    assert film_text(SAMPLE_MOVIE, None, "2020-01-01").endswith("bài đăng 400 ngày trước khởi chiếu")
    assert film_text(SAMPLE_MOVIE, None, "2030-01-01").endswith("bài đăng 400 ngày sau khởi chiếu")


def test_film_text_missing_posted_at_drops_only_the_offset_part() -> None:
    for missing in (None, "", "không phải ngày"):
        text = film_text(SAMPLE_MOVIE, None, missing)

        assert text.endswith("| khởi chiếu: 2026-12-05")
        assert "bài đăng" not in text


def test_film_text_missing_release_date_drops_both_date_parts() -> None:
    movie = {"title": "Phim Test", "cast": "A, B"}

    # Ngày khởi chiếu chỉ lấy từ released_at: không có thì dù có posted_at cũng không thêm gì.
    assert film_text(movie, "pt", "2026-12-01") == "Phim: Phim Test | từ khoá: pt | diễn viên: A, B"


def test_film_text_limits_cast_and_keywords_to_six() -> None:
    movie = {
        "title": "Phim Test",
        "cast": "A, B, C, D, E, F, G, H",
        "keywords": ["k2", "k3", "k4", "k5", "k6", "k7", "k8"],
    }

    assert film_text(movie, "k1") == "Phim: Phim Test | từ khoá: k1, k2, k3, k4, k5, k6 | diễn viên: A, B, C, D, E, F"


def test_film_text_cast_json_list_never_falls_back_to_regex() -> None:
    assert film_text({"title": "X", "cast": "[]"}, None) == "Phim: X"
    assert film_text({"title": "X", "cast": '["A", "B"]'}, None) == "Phim: X | diễn viên: A, B"
    # JSON không phải list thì tách theo dấu phân cách như chuỗi thường.
    assert film_text({"title": "X", "cast": '{"a": 1}'}, None) == 'Phim: X | diễn viên: {"a": 1}'
    # Chuỗi bắt đầu bằng "[" nhưng không phải JSON hợp lệ cũng tách theo dấu phân cách.
    assert film_text({"title": "X", "cast": "[A, B"}, None) == "Phim: X | diễn viên: [A, B"


def test_film_text_without_title_extras() -> None:
    assert film_text({"title": "Phim Test"}, None) == "Phim: Phim Test"
    # Từ khoá trùng tên phim không lặp lại.
    assert film_text({"title": "Phim Test"}, "phim test") == "Phim: Phim Test"


@pytest.mark.parametrize(
    ("title", "expected"),
    [
        ("Chị Chị Em Em 3", "3"),
        ("Dune 3: Hành Tinh Cát", "3"),
        ("QUỶ ĂN TẠNG IV", "IV"),
        ("Phim Gì Đó Phần hai", "hai"),
        ("Bò Sữa Bay", None),
    ],
)
def test_sequel_number(title: str, expected: str | None) -> None:
    assert sequel_number(title) == expected


class _FakeModel:
    def __init__(self) -> None:
        self.films: list[str] = []

    def predict(self, films: list[str], texts: list[str]) -> list[tuple[str, float]]:
        self.films.extend(films)

        return [("related", 0.995)]


def test_decide_passes_posted_at_into_film_text(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _FakeModel()
    monkeypatch.setattr(visobert_relevance, "_model", fake)
    monkeypatch.setattr(visobert_relevance, "_failed", False)
    monkeypatch.setattr(settings, "visobert_relevance_enabled", True)

    verdict = asyncio.run(visobert_relevance.decide("nội dung", SAMPLE_MOVIE, "ccee3", "2026-11-28T10:00:00+00:00"))
    asyncio.run(visobert_relevance.decide("nội dung", SAMPLE_MOVIE, "ccee3"))

    assert verdict is not None
    assert verdict["label"] == "related"
    assert fake.films[0].endswith("bài đăng 7 ngày trước khởi chiếu")
    assert "bài đăng" not in fake.films[1]


def test_default_thresholds_and_model_dir() -> None:
    assert settings.visobert_relevance_model_dir == "models/visobert-relevance-v3"
    assert settings.visobert_relevance_related_min == 0.97
    assert settings.visobert_relevance_not_related_min == 0.99


def test_decide_applies_label_thresholds(monkeypatch: pytest.MonkeyPatch) -> None:
    class _Model:
        def __init__(self, label: str, confidence: float) -> None:
            self.result = [(label, confidence)]

        def predict(self, films: list[str], texts: list[str]) -> list[tuple[str, float]]:
            return self.result

    monkeypatch.setattr(visobert_relevance, "_failed", False)
    monkeypatch.setattr(settings, "visobert_relevance_enabled", True)
    cases = [
        ("related", 0.96, False),
        ("related", 0.975, True),
        ("not_related", 0.985, False),
        ("not_related", 0.991, True),
    ]

    for label, confidence, decided in cases:
        monkeypatch.setattr(visobert_relevance, "_model", _Model(label, confidence))
        verdict = asyncio.run(visobert_relevance.decide("nội dung", SAMPLE_MOVIE, None))

        assert (verdict is not None) is decided


def test_classify_post_relevance_passes_posted_at(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[tuple] = []

    async def fake_decide(content, movie, keyword, posted_at=None):
        seen.append((keyword, posted_at))

        return {"label": "related", "confidence": 0.99, "reason": "x"}

    monkeypatch.setattr(visobert_relevance, "decide", fake_decide)
    verdict = asyncio.run(
        post_relevance.classify_post_relevance(
            content="nội dung",
            movie=SAMPLE_MOVIE,
            keyword="ccee3",
            platform="threads",
            other_titles=[],
            posted_at="2026-11-28",
        )
    )

    assert verdict is not None
    assert seen == [("ccee3", "2026-11-28")]


def test_ingest_ask_ai_verdict_passes_posted_at(monkeypatch: pytest.MonkeyPatch) -> None:
    from app.workers.ingest_consumer import main

    seen: dict = {}

    async def fake_classify(**kwargs):
        seen.update(kwargs)

    async def fake_titles():
        return []

    monkeypatch.setattr(main, "classify_post_relevance", fake_classify)
    monkeypatch.setattr(main, "tracked_titles", fake_titles)
    monkeypatch.setattr(settings, "ai_ingest_relevance", True)
    monkeypatch.setattr(settings, "relevance_rules_only", False)
    draft = {"content": "nội dung chẳng liên quan gì", "posted_at": "2026-11-28T10:00:00+00:00"}
    asyncio.run(
        main._ask_ai_verdict(
            draft, {"keyword": "ccee3"}, SAMPLE_MOVIE, platform="threads", strict=False, has_keyword=False
        )
    )

    assert seen["posted_at"] == "2026-11-28T10:00:00+00:00"


def test_relabel_job_passes_posted_at(monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts.jobs import relabel_post_relevance as job

    seen: dict = {}

    async def fake_classify(**kwargs):
        seen.update(kwargs)

    monkeypatch.setattr(job, "classify_post_relevance", fake_classify)
    monkeypatch.setattr(job, "_decide", lambda *args, **kwargs: (None, None, None))
    row = {
        "id": "p1",
        "movie_id": "m1",
        "platform": "threads",
        "content": "nội dung chẳng liên quan gì",
        "posted_at": "2026-11-28T10:00:00+00:00",
        "keyword": "ccee3",
    }
    asyncio.run(job._relabel(row, {"m1": SAMPLE_MOVIE}, [], True))

    assert seen["posted_at"] == "2026-11-28T10:00:00+00:00"


def test_build_cross_uses_only_films_with_enough_related_posts() -> None:
    args = argparse.Namespace(cross_min_related=20)
    movies = {
        "a": {"id": "a", "title": "Phim Alpha", "keywords": ["alpha"]},
        "b": {"id": "b", "title": "Phim Beta", "keywords": ["beta"]},
        "c": {"id": "c", "title": "Phim Gamma", "keywords": ["gamma"]},
    }
    pool = []

    for index in range(25):
        pool.append(
            {
                "id": f"a{index}",
                "movie_id": "a",
                "label": "related",
                "text": f"bài số {index} về phim",
                "posted_at": None,
            }
        )
        pool.append(
            {
                "id": f"b{index}",
                "movie_id": "b",
                "label": "related",
                "text": f"bài khác {index} hay quá",
                "posted_at": None,
            }
        )
    # Phim "c" chỉ có 3 bài related: không được làm nguồn lẫn đích của ghép chéo.
    for index in range(3):
        pool.append(
            {"id": f"c{index}", "movie_id": "c", "label": "related", "text": f"bài c {index}", "posted_at": None}
        )

    cross = build_cross(pool, movies, args, random.Random(1))

    assert cross
    for row in cross:
        assert row["label"] == "not_related"
        assert row["source"] == "hard_cross"
        assert row["movie_id"] in {"a", "b"}
        assert not row["id"].startswith("c")
        assert row["film"].startswith("Phim: Phim ")


def test_compute_eval_metrics_and_promotion_gate() -> None:
    labels = ("related", "not_related")
    gold = [0, 0, 1, 1]
    probs = [
        [0.995, 0.005],
        [0.992, 0.008],
        [0.005, 0.995],
        [0.004, 0.996],
    ]
    metrics = compute_eval_metrics(gold, probs, labels)
    assert metrics["accuracy"] == 1.0
    assert metrics["macro_f1"] == 1.0
    # Ngưỡng đo lấy từ settings (ngưỡng đang chạy production), không hardcode.
    assert metrics["related_min"] == settings.visobert_relevance_related_min
    assert metrics["not_related_min"] == settings.visobert_relevance_not_related_min
    assert metrics["related_precision"] == 1.0
    assert metrics["not_related_precision"] == 1.0

    # Chưa có model hiện tại để so: không tự thay, chỉ thay khi --force.
    assert should_promote(metrics, None) is False
    assert should_promote(metrics, None, force=True) is True
    assert (
        should_promote(
            {"macro_f1": 0.94, "not_related_precision": 0.96}, {"macro_f1": 0.95, "not_related_precision": 0.96}
        )
        is True
    )
    # Tụt macro_f1 quá MAX_REGRESSION (0.01) -> từ chối thay model.
    assert (
        should_promote(
            {"macro_f1": 0.90, "not_related_precision": 0.96}, {"macro_f1": 0.95, "not_related_precision": 0.96}
        )
        is False
    )
    # Tụt precision của not_related@0.95 quá 0.02 -> từ chối thay model (tránh ẩn nhầm bài thật).
    assert (
        should_promote(
            {"macro_f1": 0.95, "not_related_precision": 0.91}, {"macro_f1": 0.95, "not_related_precision": 0.96}
        )
        is False
    )

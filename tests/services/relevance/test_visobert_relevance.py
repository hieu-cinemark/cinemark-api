"""Kiểm tra ngữ cảnh phim (film_text) và cổng kiểm duyệt retrain ViSoBERT độ liên quan."""

from __future__ import annotations

from app.ml.visobert_relevance import film_text
from scripts.ml.visobert_relevance_finetune import compute_eval_metrics, should_promote


def test_film_text_includes_director_cast_and_dedups_keyword() -> None:
    movie = {
        "title": "Mẹ Mìn: Giao Kèo Với Quỷ",
        "director": "Jack Carry On",
        "cast": '["Minh Hằng", "Nhật Kim Anh", "Minh Hằng", "Rima Thanh Vy"]',
    }
    assert (
        film_text(movie, "#memin")
        == "Mẹ Mìn: Giao Kèo Với Quỷ | Jack Carry On | Minh Hằng, Nhật Kim Anh, Rima Thanh Vy | #memin"
    )
    # Từ khoá trùng tên phim thì không lặp lại.
    assert (
        film_text(movie, "Mẹ Mìn: Giao Kèo Với Quỷ")
        == "Mẹ Mìn: Giao Kèo Với Quỷ | Jack Carry On | Minh Hằng, Nhật Kim Anh, Rima Thanh Vy"
    )


def test_film_text_limits_cast_names_and_handles_missing_fields() -> None:
    movie = {
        "title": "Phim Test",
        "cast": "A, B, C, D, E, F, G, H",
    }
    assert film_text(movie, None) == "Phim Test | A, B, C, D, E, F"


def test_compute_eval_metrics_and_promotion_gate() -> None:
    labels = ("related", "not_related")
    gold = [0, 0, 1, 1]
    probs = [
        [0.95, 0.05],
        [0.92, 0.08],
        [0.02, 0.98],
        [0.04, 0.96],
    ]
    metrics = compute_eval_metrics(gold, probs, labels)
    assert metrics["accuracy"] == 1.0
    assert metrics["macro_f1"] == 1.0
    assert metrics["related_precision_90"] == 1.0
    assert metrics["not_related_precision_95"] == 1.0

    assert should_promote(metrics, None) is True
    assert (
        should_promote(
            {"macro_f1": 0.94, "not_related_precision_95": 0.96}, {"macro_f1": 0.95, "not_related_precision_95": 0.96}
        )
        is True
    )
    # Tụt macro_f1 quá MAX_REGRESSION (0.01) -> từ chối thay model.
    assert (
        should_promote(
            {"macro_f1": 0.90, "not_related_precision_95": 0.96}, {"macro_f1": 0.95, "not_related_precision_95": 0.96}
        )
        is False
    )
    # Tụt precision của not_related@0.95 quá 0.02 -> từ chối thay model (tránh ẩn nhầm bài thật).
    assert (
        should_promote(
            {"macro_f1": 0.95, "not_related_precision_95": 0.91}, {"macro_f1": 0.95, "not_related_precision_95": 0.96}
        )
        is False
    )

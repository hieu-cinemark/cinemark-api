"""Đo độ chính xác nhãn máy (cảm xúc, khía cạnh, giai đoạn) so với nhãn người.

Nhãn người nhập tay trong CSV nên chấp nhận nhiều cách viết: cảm xúc `positive`/`tich_cuc`/`khen`/`+`, khía cạnh
`dien_xuat:+, kich_ban:-`, về phim `co`/`khong`. Dùng bởi `scripts/ml/accuracy_sample.py`.
"""

from __future__ import annotations

import re
from collections import Counter
from typing import Any

from app.ai.domain.aspects import ASPECTS, parse_aspects, parse_stage
from app.core.constants import SENTIMENTS

_SENTIMENT_ALIASES = {
    "positive": "positive",
    "tich_cuc": "positive",
    "tích cực": "positive",
    "khen": "positive",
    "+": "positive",
    "negative": "negative",
    "tieu_cuc": "negative",
    "tiêu cực": "negative",
    "che": "negative",
    "chê": "negative",
    "-": "negative",
    "neutral": "neutral",
    "trung_lap": "neutral",
    "trung lập": "neutral",
    "0": "neutral",
}
_YES = {"co", "có", "yes", "y", "1", "x", "true"}
_NO = {"khong", "không", "no", "n", "0", "false"}
# Khía cạnh có ít hơn bấy nhiêu nhãn người thì không báo F1 riêng (quá ít để có nghĩa).
MIN_TAGS_PER_ASPECT = 5


def parse_human_sentiment(value: str | None) -> str | None:
    """Đổi cách viết cảm xúc của người chấm (khen/chê/+/-...) về positive/negative/neutral. Trả về None khi không nhận ra."""

    return _SENTIMENT_ALIASES.get((value or "").strip().lower())


def parse_human_aspects(value: str | None) -> list[str]:
    """Đọc ô khía cạnh người nhập ("dien_xuat:+, kich_ban:-") thành list tag hợp lệ. Trả về list, rỗng nếu không có."""
    parts = []

    for part in re.split(r"[,;\n]+", value or ""):
        if part.strip():
            parts.append(part)

    return parse_aspects(parts)


def parse_human_yes_no(value: str | None) -> bool | None:
    """Đọc ô có/không (co, yes, 1, khong, no, 0...). Trả về True/False, hoặc None khi không nhận ra."""
    text = (value or "").strip().lower()

    if text in _YES:
        return True

    if text in _NO:
        return False

    return None


def _f1(true_positive: int, false_positive: int, false_negative: int) -> dict[str, float | None]:
    """Precision, recall, F1 (làm tròn 2 số) từ số đúng/dư/thiếu; chỗ không tính được là None. Trả về dict 3 khoá."""
    precision = None

    if true_positive + false_positive:
        precision = true_positive / (true_positive + false_positive)
    recall = None

    if true_positive + false_negative:
        recall = true_positive / (true_positive + false_negative)

    f1_value = None

    if precision and recall:
        f1_value = 2 * precision * recall / (precision + recall)
    elif true_positive + false_positive + false_negative:
        f1_value = 0.0

    result: dict[str, float | None] = {"precision": None, "recall": None, "f1": None}

    if precision is not None:
        result["precision"] = round(precision, 2)

    if recall is not None:
        result["recall"] = round(recall, 2)

    if f1_value is not None:
        result["f1"] = round(f1_value, 2)

    return result


def _per_sentiment_metrics(pairs: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Precision/recall/F1 và support của từng nhãn cảm xúc trong SENTIMENTS. Trả về dict nhãn -> số đo."""
    per_sentiment = {}

    for label in SENTIMENTS:
        true_positive = 0
        false_positive = 0
        false_negative = 0

        for pair in pairs:
            human_label = pair["human"]["sentiment"]
            machine_label = pair["machine"]["sentiment"]
            if human_label == label and machine_label == label:
                true_positive += 1
            if human_label != label and machine_label == label:
                false_positive += 1
            if human_label == label and machine_label != label:
                false_negative += 1
        per_sentiment[label] = {
            **_f1(true_positive, false_positive, false_negative),
            "support": true_positive + false_negative,
        }

    return per_sentiment


def _aspect_metrics(with_insights: list[dict[str, Any]]) -> tuple[dict[str, float | None], dict[str, dict[str, Any]]]:
    """Số đo khía cạnh trên các cặp máy đã gán khía cạnh. Trả về (precision/recall/F1 gộp mọi tag, số đo riêng từng khía cạnh
    có từ MIN_TAGS_PER_ASPECT nhãn người)."""
    true_positive = 0
    false_positive = 0
    false_negative = 0
    per_aspect_counts: dict[str, Counter[str]] = {key: Counter() for key in ASPECTS}

    for pair in with_insights:
        human_tags = set(pair["human"]["aspects"])
        machine_tags = set(pair["machine"]["aspects"])
        true_positive += len(human_tags & machine_tags)
        false_positive += len(machine_tags - human_tags)
        false_negative += len(human_tags - machine_tags)

        for tag in human_tags | machine_tags:
            key = tag.rsplit(":", 1)[0]
            if tag in human_tags and tag in machine_tags:
                bucket = "tp"
            elif tag in machine_tags:
                bucket = "fp"
            else:
                bucket = "fn"
            per_aspect_counts[key][bucket] += 1

    per_aspect = {}

    for key, counts in per_aspect_counts.items():
        if counts["tp"] + counts["fn"] >= MIN_TAGS_PER_ASPECT:
            per_aspect[key] = {**_f1(counts["tp"], counts["fp"], counts["fn"]), "support": counts["tp"] + counts["fn"]}

    return _f1(true_positive, false_positive, false_negative), per_aspect


def compute_metrics(pairs: list[dict[str, Any]]) -> dict[str, Any]:
    """`pairs`: mỗi phần tử {"human": {...}, "machine": {...}}, cả hai có "sentiment" (str), "aspects" (list
    "key:+"), "stage" (str); human còn có thể có "about_film" (bool | None). Comment máy chưa gán khía cạnh
    (machine["aspects"] là None) không được tính vào phần khía cạnh/giai đoạn. Trả về dict số liệu (độ chính xác cảm
    xúc, F1 từng nhãn, F1 khía cạnh, độ chính xác giai đoạn, % bình luận nói về phim)."""
    total = len(pairs)

    sentiment_correct = 0

    for pair in pairs:
        if pair["human"]["sentiment"] == pair["machine"]["sentiment"]:
            sentiment_correct += 1

    per_sentiment = _per_sentiment_metrics(pairs)

    with_insights = []

    for pair in pairs:
        if pair["machine"].get("aspects") is not None:
            with_insights.append(pair)

    aspect_totals, per_aspect = _aspect_metrics(with_insights)

    stage_correct = 0

    for pair in with_insights:
        if parse_stage(pair["human"]["stage"]) == pair["machine"].get("stage"):
            stage_correct += 1

    about_film_answers = []

    for pair in pairs:
        if pair["human"].get("about_film") is not None:
            about_film_answers.append(pair["human"].get("about_film"))

    sentiment_accuracy = None

    if total:
        sentiment_accuracy = round(sentiment_correct * 100 / total)
    stage_accuracy = None

    if with_insights:
        stage_accuracy = round(stage_correct * 100 / len(with_insights))
    about_film_pct = None

    if about_film_answers:
        about_film_pct = round(sum(about_film_answers) * 100 / len(about_film_answers))

    return {
        "n": total,
        "sentiment_accuracy": sentiment_accuracy,
        "sentiment": per_sentiment,
        "praise_f1": per_sentiment["positive"]["f1"],
        "criticism_f1": per_sentiment["negative"]["f1"],
        "aspects_n": len(with_insights),
        "aspects": aspect_totals,
        "per_aspect": per_aspect,
        "stage_accuracy": stage_accuracy,
        # % comment mà người chấm nói CÓ nói về phim - phần còn lại là nhiễu lọt qua các bộ lọc.
        "about_film_pct": about_film_pct,
    }

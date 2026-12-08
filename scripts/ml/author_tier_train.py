"""Train mô hình phân loại tầng tác giả (owned / pro / media / outsider) từ data/author_tiers/dataset.jsonl - 18/11/2026.

Dữ liệu do scripts/ml/author_tier_export.py xuất. Đặc trưng ở app/ml/author_tier.py (dùng chung với job gắn nhãn). Chỉ cần numpy /
scipy / scikit-learn - chạy được bằng môi trường ML riêng trên Mac hoặc .venv của cinemark-api trên VPS:

    python scripts/ml/author_tier_train.py                # đo trên tập kiểm tra, không lưu
    python scripts/ml/author_tier_train.py --save         # đo, rồi lưu model nếu không tệ hơn model đang dùng
    python scripts/ml/author_tier_train.py --save --force # lưu dù tệ hơn

Mô hình: hồi quy logistic, class_weight="balanced" (outsider chiếm ~90%). Tách tập kiểm tra theo handle (StratifiedGroupKFold).
Điểm so sánh giữa hai model: macro-F1 trên tập kiểm tra - trung bình F1 của 4 tầng, nên tầng thiểu số (pro / media / owned) nặng
ký như outsider. Model mới chỉ thay model cũ khi macro-F1 không thấp hơn quá MAX_REGRESSION.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import classification_report, confusion_matrix, f1_score
from sklearn.model_selection import StratifiedGroupKFold

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))  # chạy bằng đường dẫn file vẫn import được app.ml

from app.core.logging import get_logger
from app.ml.author_tier import PLATFORMS, TIERS, Featurizer
from scripts.common.training_log import log_confusion, log_data, log_saved

logger = get_logger(__name__)

MODEL_NAME = "author_tier"

DATA = ROOT / "data" / "author_tiers" / "dataset.jsonl"
MODEL_DIR = ROOT / "models" / "author_tier"
SEED = 7
MAX_REGRESSION = 0.01


def load(path: Path) -> list[dict]:
    with path.open(encoding="utf-8") as handle:
        return [json.loads(line) for line in handle if line.strip()]


def new_model(c: float) -> LogisticRegression:
    return LogisticRegression(max_iter=1000, C=c, class_weight="balanced", solver="lbfgs")


def coverage_table(y_true: list[str], proba: np.ndarray, classes: list[str]) -> list[dict]:
    pred = np.asarray(classes)[proba.argmax(axis=1)]
    top = proba.max(axis=1)
    truth = np.asarray(y_true)
    rows = []
    for threshold in (0.5, 0.6, 0.75, 0.85, 0.9, 0.95):
        mask = top >= threshold
        if not mask.any():
            continue
        minority = mask & (pred != "outsider")
        row = {
            "threshold": threshold,
            "coverage": float(mask.mean()),
            "agreement": float((pred[mask] == truth[mask]).mean()),
            "minority_agreement": float((pred[minority] == truth[minority]).mean()) if minority.any() else None,
            "minority_cases": int(minority.sum()),
        }
        rows.append(row)
        # Ngưỡng tự tin -> % tác giả tự gắn, khớp nhãn (tổng) và khớp khi gắn tầng khác outsider (số ca).
        logger.info(
            "author_tier_coverage",
            threshold=threshold,
            coverage_percent=round(row["coverage"] * 100, 1),
            agreement_percent=round(row["agreement"] * 100, 1),
            minority_agreement_percent=round((row["minority_agreement"] or 0) * 100, 1),
            minority_cases=row["minority_cases"],
        )
    return rows


def evaluate(rows: list[dict], c: float) -> dict:
    """Tách tập kiểm tra theo handle, train, rồi đo precision / recall / F1 từng tầng, ma trận nhầm và độ phủ theo ngưỡng tự tin."""
    labels = [r["tier"] for r in rows]
    splitter = StratifiedGroupKFold(n_splits=5, shuffle=True, random_state=SEED)
    train_idx, test_idx = next(splitter.split(rows, labels, [r["handle"] for r in rows]))
    train, test = [rows[i] for i in train_idx], [rows[i] for i in test_idx]
    logger.info("author_tier_split", train=len(train), test=len(test), split_by="handle")
    started = time.monotonic()
    featurizer = Featurizer().fit(train)
    x_train, x_test = featurizer.transform(train), featurizer.transform(test)
    logger.info("author_tier_training", features=x_train.shape[1])
    model = new_model(c).fit(x_train, [r["tier"] for r in train])
    logger.info("author_tier_trained", seconds=round(time.monotonic() - started))
    y_test = [r["tier"] for r in test]
    proba = model.predict_proba(x_test)
    classes = list(model.classes_)
    pred = np.asarray(classes)[proba.argmax(axis=1)]
    # Kết quả trên tập kiểm tra: precision / recall / F1 từng tầng, rồi ma trận nhầm (hàng = nhãn thật, cột = dự đoán).
    tier_report = classification_report(y_test, pred, labels=list(TIERS), output_dict=True, zero_division=0)
    for tier in TIERS:
        logger.info(
            "author_tier_eval_tier",
            tier=tier,
            precision=round(tier_report[tier]["precision"], 3),
            recall=round(tier_report[tier]["recall"], 3),
            f1=round(tier_report[tier]["f1-score"], 3),
            support=int(tier_report[tier]["support"]),
        )
    matrix = confusion_matrix(y_test, pred, labels=list(TIERS))
    log_confusion(
        MODEL_NAME,
        list(TIERS),
        Counter({(gold, guess): int(matrix[i][j]) for i, gold in enumerate(TIERS) for j, guess in enumerate(TIERS)}),
    )
    for platform in PLATFORMS:
        idx = [i for i, r in enumerate(test) if r["platform"] == platform]
        if len(idx) >= 50:
            sub_true, sub_pred = [y_test[i] for i in idx], [pred[i] for i in idx]
            macro = f1_score(sub_true, sub_pred, labels=list(TIERS), average="macro", zero_division=0)
            logger.info("author_tier_eval_platform", platform=platform, authors=len(idx), macro_f1=round(macro, 3))
    return {
        "macro_f1": float(f1_score(y_test, pred, labels=list(TIERS), average="macro", zero_division=0)),
        "per_tier": {
            tier: {k: float(tier_report[tier][k]) for k in ("precision", "recall", "f1-score")} for tier in TIERS
        },
        "coverage": coverage_table(y_test, proba, classes),
        "test_size": len(test),
    }


def current_metrics() -> dict | None:
    path = MODEL_DIR / "metrics.json"
    return json.loads(path.read_text()) if path.exists() else None


def main(args: argparse.Namespace) -> int:
    """Đo model trên tập kiểm tra; với --save thì train lại trên toàn bộ dữ liệu và thay model nếu không tệ hơn. Trả mã thoát (2 = giữ model cũ)."""
    rows = load(DATA)
    counts = Counter(r["tier"] for r in rows)
    log_data(MODEL_NAME, labelled_authors=len(rows), labels=dict(counts))
    metrics = evaluate(rows, args.c)
    logger.info("author_tier_macro_f1", macro_f1=round(metrics["macro_f1"], 3))
    if not args.save:
        return 0
    previous = current_metrics()
    if previous and not args.force and metrics["macro_f1"] < previous["macro_f1"] - MAX_REGRESSION:
        logger.warning(
            "author_tier_model_kept",
            macro_f1=round(metrics["macro_f1"], 3),
            current_macro_f1=round(previous["macro_f1"], 3),
        )
        return 2
    import joblib
    import sklearn

    featurizer = Featurizer().fit(rows)
    final = new_model(args.c).fit(featurizer.transform(rows), [r["tier"] for r in rows])
    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    tmp = MODEL_DIR / "model.joblib.tmp"
    joblib.dump({"featurizer": featurizer, "model": final, "tiers": list(TIERS)}, tmp)
    tmp.replace(MODEL_DIR / "model.joblib")  # thay nguyên khối: job đang đọc không bao giờ thấy file dở
    (MODEL_DIR / "metrics.json").write_text(
        json.dumps(
            {
                **metrics,
                "trained_at": datetime.now(tz=UTC).isoformat(),
                "labels": dict(counts),
                "sklearn": sklearn.__version__,
                "c": args.c,
            },
            ensure_ascii=False,
            indent=1,
        )
    )
    log_saved(MODEL_NAME, MODEL_DIR, authors=len(rows))
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--c", type=float, default=4.0, help="độ mạnh regularization nghịch đảo của hồi quy logistic")
    parser.add_argument(
        "--save", action="store_true", help="train lại trên toàn bộ dữ liệu và lưu model (nếu không tệ hơn)"
    )
    parser.add_argument("--force", action="store_true", help="lưu dù macro-F1 thấp hơn model đang dùng")
    sys.exit(main(parser.parse_args()))

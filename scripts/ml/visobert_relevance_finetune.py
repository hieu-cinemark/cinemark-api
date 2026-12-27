"""Fine-tune ViSoBERT thành model ĐỘ LIÊN QUAN của bài (bài có nói về phim đích không) - model nhà trồng chạy sau
luật và trước AI. Công thức v3 (26/12/2026, thí nghiệm ở ~/cinemark-ml/relevance_v2):

- HAI nhãn related / not_related. KHÔNG dùng nhãn AI cũ (relevance_confidence trong (0, 1)) - chúng nhiễu, và model học lại
  đúng lỗi của AI.
- Đầu vào là CẶP (ngữ cảnh phim giàu, nội dung bài). Ngữ cảnh phim dựng bằng `app.ml.visobert_relevance.film_text` - CÙNG một
  hàm với lúc suy luận (tên | phần | từ khoá | đạo diễn | diễn viên | khởi chiếu | bài đăng cách khởi chiếu N ngày), nên
  đổi định dạng ở đó là đổi cả hai phía. max 192 token, cắt nội dung bài (only_second), không bao giờ cắt ngữ cảnh phim.
- Nguồn dữ liệu có trên production: bài đã gán nhãn bằng LUẬT (relevance_confidence NULL hoặc 1.0), tối đa --per-film bài
  mỗi (phim, nhãn). Nguồn chỉ có ở máy local (gắn tay, Haiku, bài rác khó "hard_junk", bài khôi phục "hard_pos") đặt thành
  file .jsonl trong --extra-dir (mặc định data/visobert/relevance_v3/), mỗi dòng:
  {"id", "movie_id", "text", "label": "related"|"not_related", "keyword"?, "posted_at"?, "source"?}. Dòng có movie_id không còn
  trong bảng movies bị bỏ.
- Ví dụ khó: (1) file extra (hard_junk / hard_pos), (2) ghép chéo "hard_cross": bài related của phim A ghép ngữ cảnh phim B
  (bài không nhắc tên / từ khoá B) -> not_related; chỉ dùng phim có từ --cross-min-related bài related trở lên, ưu tiên B
  cùng chữ trong tên với A.
- Lô 16 x cộng dồn gradient 2, lr 2e-5, GIỮ CHECKPOINT EPOCH 1 (--keep-epoch) của lịch học 2 epoch: các epoch sau quá khớp.
- Bộ kiểm tra là các PHIM GIỮ RIÊNG (model không thấy lúc huấn luyện). Khởi tạo từ models/visobert-cinemark.

Dữ liệu tải về data/visobert/relevance_v3_rules.jsonl (chỉ ở máy local, không commit).

Cách dùng:
    python -m scripts.ml.visobert_relevance_finetune                    # tải dữ liệu (lần đầu), huấn luyện, đo
    python -m scripts.ml.visobert_relevance_finetune --refresh-data --promote-to models/visobert-relevance-v3
    python -m scripts.ml.visobert_relevance_finetune --extra-dir /đường/dẫn/relevance_v3
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import re
import shutil
import sys
import time
import unicodedata
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

from sqlalchemy import func, or_, select

from app.core.config import settings
from app.core.jsonutil import read_jsonl
from app.core.logging import get_logger
from app.ml.visobert_relevance import film_text
from app.repositories.d1.posts.post_filters import MIN_CONTENT_LENGTH
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import keywords as keywords_table
from app.repositories.d1.tables import posts as posts_table
from app.workers.ingest_consumer.main import tracked_movies
from scripts.common.torch_runtime import load_tokenizer, pick_device, train_steps, warmup_linear_scheduler
from scripts.common.training_log import log_accuracy, log_confusion, log_data, log_progress, log_saved

logger = get_logger(__name__)

MODEL_NAME = "relevance"

ROOT = Path(__file__).resolve().parents[2]
DATA_FILE = ROOT / "data" / "visobert" / "relevance_v3_rules.jsonl"  # khác tên file cũ (nhãn AI) để không nạp nhầm
EXTRA_DIR = ROOT / "data" / "visobert" / "relevance_v3"  # nguồn chỉ có ở máy local: gắn tay, Haiku, hard_junk, hard_pos
INIT_MODEL = ROOT / "models" / "visobert-cinemark"
OUT_DIR = ROOT / "models" / "visobert-relevance-v3"
LABELS: tuple[str, ...] = ("related", "not_related")
MAX_TOKENS = 192  # ngữ cảnh phim giàu + nội dung bài; chỉ cắt nội dung bài (truncation="only_second")
CONTENT_CHARS = 600
MAX_REGRESSION = 0.01
CROSS_MAX_ROWS = 2500  # tổng số dòng ghép chéo
CROSS_MAX_PER_FILM = 120  # tối đa số dòng ghép chéo lấy từ bài của một phim A
CROSS_NEAR_RATE = 0.5  # xác suất chọn phim B cùng chữ trong tên với A


def compute_eval_metrics(
    gold: list[int],
    probs: list[list[float]],
    labels: tuple[str, ...] = LABELS,
) -> dict[str, float | int | None]:
    """Tính accuracy, macro_f1 và độ chính xác (precision) của từng nhãn ở ĐÚNG ngưỡng đang chạy production
    (settings.visobert_relevance_related_min / _not_related_min), để cổng thay model đo cùng thước với lúc phục vụ."""
    related_min = settings.visobert_relevance_related_min
    not_related_min = settings.visobert_relevance_not_related_min
    preds = [max(range(len(labels)), key=p.__getitem__) for p in probs]
    total = max(1, len(gold))
    acc = sum(p == g for p, g in zip(preds, gold, strict=True)) / total
    f1_scores: list[float] = []

    for idx in range(len(labels)):
        tp = sum(1 for g, p in zip(gold, preds, strict=True) if g == idx and p == idx)
        fp = sum(1 for g, p in zip(gold, preds, strict=True) if g != idx and p == idx)
        fn = sum(1 for g, p in zip(gold, preds, strict=True) if g == idx and p != idx)
        denom = 2 * tp + fp + fn
        f1_scores.append((2 * tp / denom) if denom > 0 else 0.0)

    def _precision_at(target_label: str, threshold: float) -> float | None:
        if target_label not in labels:
            return None
        target_idx = labels.index(target_label)
        picked = [g == p for g, p, pr in zip(gold, preds, probs, strict=True) if p == target_idx and pr[p] >= threshold]
        return (sum(picked) / len(picked)) if picked else None

    return {
        "eval_count": len(gold),
        "accuracy": round(acc, 4),
        "macro_f1": round(sum(f1_scores) / len(f1_scores), 4),
        "related_min": related_min,
        "not_related_min": not_related_min,
        "related_precision": (round(v, 4) if (v := _precision_at("related", related_min)) is not None else None),
        "not_related_precision": (
            round(v, 4) if (v := _precision_at("not_related", not_related_min)) is not None else None
        ),
    }


def should_promote(
    candidate: dict[str, float | int | None],
    current: dict[str, float | int | None] | None,
    *,
    max_regression: float = MAX_REGRESSION,
    force: bool = False,
) -> bool:
    """Cổng kiểm duyệt trước khi thay model production: không được tụt macro_f1 quá `max_regression`
    và không tụt precision của not_related (ở ngưỡng production) quá 0.02 (tránh ẩn nhầm bài thật).
    Không có model hiện tại để so (`current` None) thì KHÔNG tự thay: cần `force=True` (--force) rõ ràng.

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """

    if force:
        return True

    if current is None:
        return False

    cand_f1 = float(candidate.get("macro_f1") or 0.0)
    curr_f1 = float(current.get("macro_f1") or 0.0)

    if cand_f1 < curr_f1 - max_regression:
        return False

    cand_neg = candidate.get("not_related_precision")
    curr_neg = current.get("not_related_precision")

    return not (cand_neg is not None and curr_neg is not None and float(cand_neg) < float(curr_neg) - 0.02)


def _fold(text: str | None) -> str:
    """Bỏ dấu, hạ chữ thường, chỉ giữ chữ-số: dùng để kiểm tra bài có nhắc tên phim B không."""
    folded = unicodedata.normalize("NFD", (text or "").lower()).replace("đ", "d")
    folded = "".join(ch for ch in folded if unicodedata.category(ch) != "Mn")

    return re.sub(r"[^a-z0-9]+", "", folded)


def _title_words(title: str | None) -> set[str]:
    """Các chữ (từ 2 ký tự) trong tên phim, để tìm phim B cùng chữ với phim A."""

    return {word for word in re.findall(r"\w+", (title or "").lower()) if len(word) >= 2}


async def download(args: argparse.Namespace, movies: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """Tải từ D1 các bài mang nhãn do LUẬT gán (relevance_confidence NULL hoặc 1.0 - bỏ mọi nhãn AI) làm dữ liệu huấn luyện:
    với mỗi (phim, nhãn) lấy `args.per_film` bài mới nhất. Bài related phải khớp từ khoá (keyword_match = 1). Lưu file local
    để lần sau không cần tải lại."""
    rows: list[dict[str, Any]] = []

    for movie_id in movies:
        for label in LABELS:
            p = posts_table.alias("p")
            k = keywords_table.alias("k")
            conditions = [
                p.c.movie_id == movie_id,
                p.c.relevance_label == label,
                or_(p.c.relevance_confidence.is_(None), p.c.relevance_confidence >= 1),
                func.length(func.trim(p.c.content)) >= MIN_CONTENT_LENGTH,
            ]

            if label == "related":
                conditions.append(p.c.keyword_match == 1)
            stmt = (
                select(
                    p.c.id,
                    p.c.movie_id,
                    p.c.posted_at,
                    func.substr(p.c.content, 1, CONTENT_CHARS).label("content"),
                    k.c.keyword,
                )
                .select_from(p.outerjoin(k, k.c.id == p.c.keyword_id))
                .where(*conditions)
                .order_by(p.c.posted_at.desc())
                .limit(args.per_film)
            )
            page = await d1_exec(stmt, timeout=120.0)

            if page is None:
                raise RuntimeError("download_failed")

            for r in page:
                rows.append(
                    {
                        "id": r["id"],
                        "movie_id": r["movie_id"],
                        "keyword": r["keyword"],
                        "posted_at": r["posted_at"],
                        "text": " ".join((r["content"] or "").split()),
                        "label": label,
                        "source": "rule_" + label,
                    }
                )
        logger.info("finetune_download_progress", model=MODEL_NAME, rows=len(rows))
    DATA_FILE.parent.mkdir(parents=True, exist_ok=True)
    DATA_FILE.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in rows), encoding="utf-8")

    return rows


def normalize_extra_row(
    item: dict[str, Any], movies: dict[str, dict[str, Any]], default_source: str
) -> dict[str, Any] | None:
    """Một dòng file extra đã chuẩn hoá, hoặc None khi không hợp lệ: nhãn lạ, phim không còn trong bảng movies, thiếu id hoặc
    nội dung trống. Dùng chung cho load_extra và cổng kiểm tra của job retrain (has_extra_data)."""
    label = item.get("label")
    movie_id = item.get("movie_id")
    text = " ".join(str(item.get("text") or "").split())

    if label not in LABELS:
        return None

    if movie_id not in movies:
        return None

    if not item.get("id") or not text:
        return None

    return {
        "id": str(item["id"]),
        "movie_id": movie_id,
        "keyword": item.get("keyword"),
        "posted_at": item.get("posted_at"),
        "text": text[:CONTENT_CHARS],
        "label": label,
        "source": item.get("source") or default_source,
    }


def load_extra(extra_dir: Path, movies: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """Đọc mọi file .jsonl trong `extra_dir` (nguồn chỉ có ở máy local: gắn tay, Haiku, hard_junk, hard_pos).

    Dòng không hợp lệ (xem normalize_extra_row) thì bỏ. Thư mục không có thì trả danh sách rỗng và ghi cảnh báo."""
    rows: list[dict[str, Any]] = []

    if not extra_dir.is_dir():
        logger.warning("relevance_extra_missing", path=str(extra_dir))

        return rows

    for path in sorted(extra_dir.glob("*.jsonl")):
        added = 0

        for item in read_jsonl(path):
            row = normalize_extra_row(item, movies, path.stem)

            if row is None:
                continue
            rows.append(row)
            added += 1
        logger.info("relevance_extra_loaded", file=path.name, rows=added)

    if not rows:
        logger.warning("relevance_extra_empty", path=str(extra_dir))

    return rows


def merge_rows(extra: list[dict[str, Any]], downloaded: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Gộp hai nguồn, bỏ trùng theo id: dòng từ file extra (gắn tay / Haiku) thắng dòng nhãn luật."""
    merged: list[dict[str, Any]] = []
    seen: set[str] = set()

    for row in [*extra, *downloaded]:
        if row["id"] in seen:
            continue
        seen.add(row["id"])
        merged.append(row)

    return merged


def attach_film(rows: list[dict[str, Any]], movies: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """Gắn ngữ cảnh phim vào từng dòng bằng ĐÚNG hàm của suy luận (film_text); bỏ dòng có phim không còn trong bảng movies."""
    result: list[dict[str, Any]] = []

    for row in rows:
        movie = movies.get(row["movie_id"])

        if movie is None:
            continue
        result.append({**row, "film": film_text(movie, row.get("keyword"), row.get("posted_at"))})

    return result


def build_cross(
    pool: list[dict[str, Any]], movies: dict[str, dict[str, Any]], args: argparse.Namespace, rng: random.Random
) -> list[dict[str, Any]]:
    """Ví dụ khó "hard_cross": bài related của phim A ghép ngữ cảnh phim B (bài không nhắc tên / từ khoá B) -> not_related.

    Chỉ dùng phim có từ `args.cross_min_related` bài related trở lên (cả A lẫn B); ưu tiên B cùng chữ trong tên với A (thương
    hiệu / cụm từ chung) với xác suất CROSS_NEAR_RATE. Chỉ lấy từ `pool` (phim huấn luyện, không có phim giữ riêng)."""
    related_by_film: dict[str, list[dict[str, Any]]] = defaultdict(list)

    for row in pool:
        if row["label"] == "related":
            related_by_film[row["movie_id"]].append(row)
    films = sorted(f for f, items in related_by_film.items() if len(items) >= args.cross_min_related and f in movies)
    words = {f: _title_words(movies[f].get("title")) for f in films}
    sources = [row for f in films for row in related_by_film[f]]
    rng.shuffle(sources)
    cross: list[dict[str, Any]] = []
    per_film: Counter[str] = Counter()

    if len(films) < 2:
        return cross

    for row in sources:
        if len(cross) >= CROSS_MAX_ROWS:
            break

        if per_film[row["movie_id"]] >= CROSS_MAX_PER_FILM:
            continue
        candidates = [f for f in films if f != row["movie_id"]]
        near = [f for f in candidates if words[f] & words[row["movie_id"]]]
        other = rng.choice(near) if near and rng.random() < CROSS_NEAR_RATE else rng.choice(candidates)
        movie = movies[other]
        names = [movie.get("title"), *(movie.get("keywords") or [])]
        folded_text = _fold(row["text"])
        mentions_other = any(len(_fold(name)) >= 3 and _fold(name) in folded_text for name in names)

        if mentions_other:
            continue
        keywords = [kw for kw in (movie.get("keywords") or []) if kw]
        keyword = rng.choice(keywords) if keywords else movie.get("title")
        cross.append(
            {
                **row,
                "id": f"{row['id']}#x{other[-8:]}",
                "movie_id": other,
                "keyword": keyword,
                "label": "not_related",
                "source": "hard_cross",
                "film": film_text(movie, keyword, row.get("posted_at")),
            }
        )
        per_film[row["movie_id"]] += 1

    return cross


def split_by_film(rows: list[dict[str, str]], args: argparse.Namespace, rng: random.Random):
    """Bộ kiểm tra = bài của một nhóm phim ngẫu nhiên (không lấy phim quá lớn - chúng là phần lớn dữ liệu huấn luyện) đủ
    ít nhất --eval-min-negative bài not_related; bài "related" của bộ kiểm tra lấy mẫu còn --eval-related."""
    by_film: dict[str, list[dict[str, str]]] = defaultdict(list)
    for row in rows:
        by_film[row["movie_id"]].append(row)
    films = [f for f in by_film if len(by_film[f]) <= 0.15 * len(rows)]
    for _ in range(200):
        rng.shuffle(films)
        held: list[str] = []
        negatives = 0
        for film in films:
            if negatives >= args.eval_min_negative and len(held) >= args.eval_films:
                break
            held.append(film)
            negatives += sum(1 for r in by_film[film] if r["label"] == "not_related")
        eval_rows = [r for f in held for r in by_film[f]]
        if (
            negatives >= args.eval_min_negative
            and len(held) >= args.eval_films
            and set(LABELS) <= {r["label"] for r in eval_rows}
        ):
            held_set = set(held)
            related = [r for r in eval_rows if r["label"] == "related"]
            rng.shuffle(related)
            eval_rows = [r for r in eval_rows if r["label"] != "related"] + related[: args.eval_related]
            return eval_rows, [r for r in rows if r["movie_id"] not in held_set], held_set
    raise RuntimeError("Could not split a validation set with enough not_related posts")


def train(rows: list[dict[str, Any]], movies: dict[str, dict[str, Any]], args: argparse.Namespace) -> None:
    """Fine-tune ViSoBERT thành model độ liên quan của bài từ dữ liệu đã tải, đánh giá trên phim giữ riêng và lưu model cùng
    chỉ số (checkpoint của epoch `args.keep_epoch`)."""
    import torch
    from transformers import AutoModelForSequenceClassification

    rng = random.Random(42)
    eval_rows, pool, held = split_by_film(rows, args, rng)
    by_label: dict[str, list[dict[str, Any]]] = {label: [] for label in LABELS}

    for row in pool:
        by_label[row["label"]].append(row)

    for items in by_label.values():
        rng.shuffle(items)
    # Ví dụ khó từ file extra (hard_junk, hard_pos) luôn giữ nguyên; chỉ giới hạn phần còn lại theo nhãn.
    hard_rows = [r for r in pool if str(r.get("source", "")).startswith("hard_")]
    plain = {
        label: [r for r in items if not str(r.get("source", "")).startswith("hard_")]
        for label, items in by_label.items()
    }
    train_rows = [r for label in LABELS for r in plain[label][: args.per_class]] + hard_rows
    cross_rows = build_cross(pool, movies, args, rng)
    train_rows.extend(cross_rows)
    rng.shuffle(train_rows)
    counts = Counter(r["label"] for r in train_rows)
    log_data(
        MODEL_NAME,
        train=len(train_rows),
        train_labels=dict(counts),
        train_sources=dict(Counter(r.get("source") for r in train_rows)),
        cross=len(cross_rows),
        eval=len(eval_rows),
        held_out_films=len(held),
        eval_labels=dict(Counter(r["label"] for r in eval_rows)),
    )

    device = pick_device(torch)
    tokenizer = load_tokenizer(INIT_MODEL)
    model = AutoModelForSequenceClassification.from_pretrained(
        INIT_MODEL,
        num_labels=len(LABELS),
        id2label=dict(enumerate(LABELS)),
        label2id={label: i for i, label in enumerate(LABELS)},
        ignore_mismatched_sizes=True,  # đầu phân loại cảm xúc 3 nhãn -> đầu độ liên quan mới
    ).to(device)
    label_id = {label: i for i, label in enumerate(LABELS)}
    # Nhãn ít mẫu nặng hơn trong hàm mất mát để model không lờ nó đi.
    weights = torch.tensor([len(train_rows) / (len(LABELS) * max(1, counts[label])) for label in LABELS], device=device)
    loss_fn = torch.nn.CrossEntropyLoss(weight=weights)

    def batches(data: list[dict[str, Any]], size: int):
        for i in range(0, len(data), size):
            chunk = data[i : i + size]
            enc = tokenizer(
                [r["film"] for r in chunk],
                [r["text"] for r in chunk],
                padding=True,
                truncation="only_second",
                max_length=MAX_TOKENS,
                return_tensors="pt",
            ).to(device)
            yield enc, torch.tensor([label_id.get(r["label"], 0) for r in chunk], device=device)

    def predict(data: list[dict[str, Any]]) -> list[list[float]]:
        probs: list[list[float]] = []
        with torch.inference_mode():
            for enc, _ in batches(data, 64):
                probs.extend(torch.softmax(model(**enc).logits.float(), dim=-1).cpu().tolist())
        return probs

    def evaluate() -> dict[str, float | int | None]:
        model.eval()
        probs = predict(eval_rows)
        gold = [label_id[r["label"]] for r in eval_rows]
        preds = [max(range(len(LABELS)), key=p.__getitem__) for p in probs]
        acc = sum(p == g for p, g in zip(preds, gold, strict=True)) / len(gold)
        matrix = Counter((LABELS[g], LABELS[p]) for p, g in zip(preds, gold, strict=True))
        # Dòng = nhãn chuẩn, cột = model.
        log_accuracy(MODEL_NAME, acc, tag="khớp nhãn")
        log_confusion(MODEL_NAME, LABELS, matrix)
        metrics = compute_eval_metrics(gold, probs, LABELS)
        # Ngưỡng tự tin: model chỉ tự quyết khi đủ chắc, còn lại để AI.
        for threshold in (0.9, 0.95, 0.97, 0.99):
            decided = [(g, p) for g, p, pr in zip(gold, preds, probs, strict=True) if pr[p] >= threshold]

            if not decided:
                continue
            ok = sum(g == p for g, p in decided) / len(decided)
            neg = [(g, p) for g, p in decided if LABELS[p] == "not_related"]
            neg_prec = sum(g == p for g, p in neg) / len(neg) if neg else float("nan")
            logger.info(
                "relevance_eval_threshold",
                threshold=threshold,
                decided_percent=round(len(decided) / len(gold) * 100, 1),
                agreement_percent=round(ok * 100, 1),
                not_related_precision_percent=round(neg_prec * 100, 1) if neg else None,
                not_related_decided=len(neg),
            )
        model.train()

        return metrics

    optimizer = torch.optim.AdamW(model.parameters(), lr=args.lr, weight_decay=0.01)
    effective_batch = args.batch_size * args.accum
    steps = train_steps(args.epochs, len(train_rows), effective_batch)
    scheduler = warmup_linear_scheduler(torch, optimizer, steps)
    model.train()
    step, started = 0, time.monotonic()
    last_metrics: dict[str, float | int | None] = {}

    for epoch in range(args.epochs):
        rng.shuffle(train_rows)
        micro = 0
        batch_count = (len(train_rows) + args.batch_size - 1) // args.batch_size

        for enc, labels in batches(train_rows, args.batch_size):
            loss = loss_fn(model(**enc).logits, labels) / args.accum
            loss.backward()
            micro += 1

            # Cộng dồn gradient: chỉ cập nhật sau mỗi `accum` lô nhỏ (và ở lô cuối epoch).
            if micro % args.accum != 0 and micro != batch_count:
                continue
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            optimizer.step()
            scheduler.step()
            optimizer.zero_grad(set_to_none=True)
            step += 1

            if step % 100 == 0:
                log_progress(MODEL_NAME, epoch, step, steps, loss.item() * args.accum, started)
        logger.info(
            "finetune_epoch_done", model=MODEL_NAME, epoch=epoch + 1, minutes=round((time.monotonic() - started) / 60)
        )

        # Giữ checkpoint epoch `keep_epoch` (lịch học vẫn tính theo `epochs`): các epoch sau quá khớp nên dừng ở đây.
        if epoch + 1 >= args.keep_epoch:
            last_metrics = evaluate()

            break

    target_dir = args.promote_to
    save_dir = (target_dir.parent / f"{target_dir.name}.candidate") if target_dir else args.out
    save_dir.mkdir(parents=True, exist_ok=True)
    model.save_pretrained(save_dir)
    tokenizer.save_pretrained(save_dir)
    (save_dir / "held_out_films.json").write_text(json.dumps(sorted(held)), encoding="utf-8")
    (save_dir / "metrics.json").write_text(json.dumps(last_metrics, ensure_ascii=False, indent=2), encoding="utf-8")
    log_saved(MODEL_NAME, save_dir)

    if target_dir is None:
        return

    current_metrics: dict[str, float | int | None] | None = None
    if (target_dir / "model.safetensors").exists():
        from transformers import PreTrainedTokenizerFast

        curr_tok = PreTrainedTokenizerFast.from_pretrained(str(target_dir))
        curr_model = AutoModelForSequenceClassification.from_pretrained(str(target_dir)).to(device).eval()
        curr_id2label = {int(k): v for k, v in curr_model.config.id2label.items()}
        curr_probs: list[list[float]] = []
        with torch.inference_mode():
            for i in range(0, len(eval_rows), 128):
                chunk = eval_rows[i : i + 128]
                enc = curr_tok(
                    [r["film"] for r in chunk],
                    [r["text"] for r in chunk],
                    padding=True,
                    truncation="only_second",
                    max_length=MAX_TOKENS,
                    return_tensors="pt",
                ).to(device)
                raw_probs = torch.softmax(curr_model(**enc).logits.float(), dim=-1).cpu().tolist()
                for row_prob in raw_probs:
                    mapped = [0.0] * len(LABELS)
                    for idx, label in curr_id2label.items():
                        if label in label_id:
                            mapped[label_id[label]] = row_prob[idx]
                    curr_probs.append(mapped)
        current_metrics = compute_eval_metrics([label_id[r["label"]] for r in eval_rows], curr_probs, LABELS)

    if not should_promote(last_metrics, current_metrics, force=args.force):
        # Chưa có model hiện tại để so: giữ lại ứng viên cho người xem xét (chạy lại với --force để thay).
        if current_metrics is not None:
            shutil.rmtree(save_dir, ignore_errors=True)
        logger.warning(
            "relevance_retrain_rejected",
            candidate=last_metrics,
            current=current_metrics,
        )
        raise SystemExit(2)

    backup_dir = target_dir.parent / f"{target_dir.name}.prev"
    if backup_dir.exists():
        shutil.rmtree(backup_dir)
    if target_dir.exists():
        target_dir.rename(backup_dir)
    save_dir.rename(target_dir)
    if backup_dir.exists():
        shutil.rmtree(backup_dir, ignore_errors=True)
    log_saved(MODEL_NAME, target_dir)


async def main(args: argparse.Namespace) -> None:
    """Chạy trọn quy trình: nạp danh sách phim, dữ liệu (D1 + file extra), huấn luyện và đo model.

    Dữ liệu D1 lấy từ file local nếu đã có; truyền ``--refresh-data`` (hoặc chạy lần đầu) thì tải lại. Ngữ cảnh phim được dựng
    lại mỗi lần chạy từ bảng movies / keywords bằng cùng hàm với suy luận.

    Args:
        args: Tham số dòng lệnh đã parse, xem khối ``__main__`` cuối file.

    Returns:
        None. Model lưu xuống đĩa theo ``--out``, hoặc thay model đang chạy khi dùng ``--promote-to``.
    """
    movies = await tracked_movies()

    if args.refresh_data or not DATA_FILE.exists():
        downloaded = await download(args, movies)
    else:
        downloaded = read_jsonl(DATA_FILE)
    rows = attach_film(merge_rows(load_extra(args.extra_dir, movies), downloaded), movies)
    log_data(
        MODEL_NAME,
        labelled=len(rows),
        labels=dict(Counter(r["label"] for r in rows)),
        films=len({r["movie_id"] for r in rows}),
    )

    await asyncio.to_thread(train, rows, movies, args)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--per-class", type=int, default=15000, help="tối đa ngần này mẫu mỗi nhãn (mặc định 15000)")
    parser.add_argument("--per-film", type=int, default=700, help="tải tối đa ngần này bài mỗi (phim, nhãn) từ D1")
    parser.add_argument(
        "--eval-min-negative", type=int, default=300, help="bộ kiểm tra có ít nhất ngần này bài not_related"
    )
    parser.add_argument("--eval-films", type=int, default=8, help="bộ kiểm tra có ít nhất ngần này phim")
    parser.add_argument("--eval-related", type=int, default=3000, help="lấy mẫu ngần này bài related cho bộ kiểm tra")
    parser.add_argument(
        "--cross-min-related", type=int, default=20, help="phim cần ít nhất ngần này bài related để ghép chéo"
    )
    parser.add_argument("--epochs", type=int, default=2, help="độ dài lịch học (số epoch)")
    parser.add_argument("--keep-epoch", type=int, default=1, help="giữ checkpoint của epoch này rồi dừng")
    parser.add_argument("--batch-size", type=int, default=16)
    parser.add_argument("--accum", type=int, default=2, help="cộng dồn gradient (lô hiệu dụng = batch-size x accum)")
    parser.add_argument("--lr", type=float, default=2e-5)
    parser.add_argument("--refresh-data", action="store_true")
    parser.add_argument(
        "--extra-dir",
        type=Path,
        default=EXTRA_DIR,
        help="thư mục file .jsonl nguồn chỉ có ở local (gắn tay, Haiku, hard_*)",
    )
    parser.add_argument("--out", type=Path, default=OUT_DIR)
    parser.add_argument(
        "--promote-to",
        type=Path,
        default=None,
        help="train ra thư mục tạm, đo với model đang chạy trên cùng phim giữ riêng rồi mới thay thế (exit 2 nếu kém hơn)",
    )
    parser.add_argument("--force", action="store_true", help="ép thay model khi dùng --promote-to")
    try:
        asyncio.run(main(parser.parse_args()))
    except SystemExit as exc:
        sys.exit(exc.code)

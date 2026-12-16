"""Fine-tune ViSoBERT thành model ĐỘ LIÊN QUAN của bài viết (bài có nói về phim đích không) - model nhà trồng chạy sau
luật và trước AI (2026-10-22): bài model đủ chắc thì không tốn lời gọi AI, chỉ ca khó mới gọi Bee.

Dữ liệu: bài đã được AI gán nhãn (relevance_confidence trong (0, 1) - nhãn luật ghi 1.0 / NULL nên không học lại luật),
3 nhãn related / not_related / uncertain. Đầu vào là CẶP (tên phim + từ khoá, nội dung bài) vì cùng một bài có thể liên
quan phim này mà không liên quan phim khác. Bộ kiểm tra là các PHIM GIỮ RIÊNG (model không thấy lúc huấn luyện) - tuần
nào cũng có phim mới nên phải đo trên phim lạ. Khởi tạo từ model cảm xúc đã fine-tune trên bình luận phim
(models/visobert-cinemark, đã quen ngôn ngữ mạng xã hội về phim), thay đầu phân loại 3 nhãn mới.

Dữ liệu tải về data/visobert/relevance.jsonl (chỉ ở máy local, không commit); model lưu ở models/visobert-relevance/.

Cách dùng:
    python -m scripts.ml.visobert_relevance_finetune                    # tải dữ liệu (lần đầu), huấn luyện, đo
    python -m scripts.ml.visobert_relevance_finetune --per-class 10000 --epochs 1
    python -m scripts.ml.visobert_relevance_finetune --refresh-data
    python -m scripts.ml.visobert_relevance_finetune --two-class      # chỉ related / not_related (bỏ bài AI "uncertain")
    python -m scripts.ml.visobert_relevance_finetune --two-class --relabel   # bài "uncertain" lấy nhãn AI gán lại
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import time
from collections import Counter, defaultdict
from pathlib import Path

from sqlalchemy import func, select

from app.core.jsonutil import read_jsonl
from app.core.logging import get_logger
from app.ml.visobert_relevance import film_text
from app.repositories.d1.posts.post_filters import MIN_CONTENT_LENGTH
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import keywords as keywords_table
from app.repositories.d1.tables import movies as movies_table
from app.repositories.d1.tables import posts as posts_table
from scripts.common.torch_runtime import load_tokenizer, pick_device, train_steps, warmup_linear_scheduler
from scripts.common.training_log import log_accuracy, log_confusion, log_data, log_progress, log_saved

logger = get_logger(__name__)

MODEL_NAME = "relevance"

ROOT = Path(__file__).resolve().parents[2]
DATA_FILE = ROOT / "data" / "visobert" / "relevance.jsonl"
RELABEL_FILE = ROOT / "data" / "visobert" / "relevance_relabel.jsonl"  # nhãn Haiku gán sẵn
import shutil
import sys

HAND_FILE = ROOT / "data" / "visobert" / "relevance_hand.jsonl"
INIT_MODEL = ROOT / "models" / "visobert-cinemark"
OUT_DIR = ROOT / "models" / "visobert-relevance"
LABELS: tuple[str, ...] = ("related", "not_related", "uncertain")
MAX_TOKENS = 192  # đủ chứa tên phim + đạo diễn/diễn viên + nội dung bài
CONTENT_CHARS = 600
FETCH_PAGE = 5000
MAX_REGRESSION = 0.01


def compute_eval_metrics(
    gold: list[int],
    probs: list[list[float]],
    labels: tuple[str, ...] = LABELS,
) -> dict[str, float | int | None]:
    """Tính accuracy, macro_f1 và độ chính xác theo ngưỡng production (0.90 related, 0.95 not_related)."""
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
        "related_precision_90": (round(v, 4) if (v := _precision_at("related", 0.90)) is not None else None),
        "not_related_precision_95": (round(v, 4) if (v := _precision_at("not_related", 0.95)) is not None else None),
    }


def should_promote(
    candidate: dict[str, float | int | None],
    current: dict[str, float | int | None] | None,
    *,
    max_regression: float = MAX_REGRESSION,
) -> bool:
    """Cổng kiểm duyệt trước khi thay model production: không được tụt macro_f1 quá `max_regression`
    và không tụt precision của `not_related@0.95` quá 0.02 (tránh ẩn nhầm bài thật).

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """

    if current is None:
        return True

    cand_f1 = float(candidate.get("macro_f1") or 0.0)
    curr_f1 = float(current.get("macro_f1") or 0.0)

    if cand_f1 < curr_f1 - max_regression:
        return False

    cand_neg = candidate.get("not_related_precision_95")
    curr_neg = current.get("not_related_precision_95")

    return not (cand_neg is not None and curr_neg is not None and float(cand_neg) < float(curr_neg) - 0.02)


async def download() -> list[dict[str, str]]:
    """Tải từ D1 các bài đã có nhãn độ liên quan do AI gán (relevance_confidence trong (0, 1)) làm dữ liệu huấn luyện,
    phân trang theo id, trả danh sách dòng văn bản + nhãn."""
    rows: list[dict[str, str]] = []
    last_id = ""
    while True:
        p = posts_table.alias("p")
        m = movies_table.alias("m")
        k = keywords_table.alias("k")
        stmt = (
            select(
                p.c.id,
                p.c.movie_id,
                m.c.title,
                m.c.director,
                m.c.cast.label("cast"),
                func.substr(p.c.content, 1, CONTENT_CHARS).label("content"),
                p.c.relevance_label,
                k.c.keyword,
            )
            .select_from(p.join(m, m.c.id == p.c.movie_id).outerjoin(k, k.c.id == p.c.keyword_id))
            .where(
                p.c.relevance_confidence > 0,
                p.c.relevance_confidence < 1,
                p.c.relevance_label.in_(LABELS),
                func.length(func.trim(p.c.content)) >= MIN_CONTENT_LENGTH,
                p.c.id > last_id,
            )
            .order_by(p.c.id)
            .limit(FETCH_PAGE)
        )
        page = await d1_exec(stmt, timeout=120.0)
        if page is None:
            raise RuntimeError("download_failed")
        if not page:
            break
        rows.extend(
            {
                "id": r["id"],
                "movie_id": r["movie_id"],
                "film": film_text(r, r["keyword"]),
                "text": " ".join((r["content"] or "").split()),
                "label": r["relevance_label"],
            }
            for r in page
        )
        last_id = page[-1]["id"]
        logger.info("finetune_download_progress", model=MODEL_NAME, rows=len(rows))
    DATA_FILE.parent.mkdir(parents=True, exist_ok=True)
    DATA_FILE.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in rows), encoding="utf-8")
    return rows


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


def train(rows: list[dict[str, str]], args: argparse.Namespace) -> None:
    """Fine-tune ViSoBERT thành model độ liên quan của bài từ dữ liệu đã tải, đánh giá trên tập giữ riêng và lưu model
    cùng chỉ số."""
    import torch
    from transformers import AutoModelForSequenceClassification

    rng = random.Random(42)
    eval_rows, pool, held = split_by_film(rows, args, rng)
    # --two-class: bài AI "uncertain" của phim giữ riêng không chấm đúng/sai, chỉ đo model tự quyết bao nhiêu bài trong
    # số đó (khi chạy thật model vẫn gặp loại bài này - phần tự quyết ấy là rủi ro).
    unsure_rows = [r for r in eval_rows if r["label"] not in LABELS]
    eval_rows = [r for r in eval_rows if r["label"] in LABELS]
    pool = [r for r in pool if r["label"] in LABELS]
    by_label: dict[str, list[dict[str, str]]] = {label: [] for label in LABELS}
    for row in pool:
        by_label[row["label"]].append(row)
    for items in by_label.values():
        rng.shuffle(items)
    train_rows = [r for label in LABELS for r in by_label[label][: args.per_class]]
    rng.shuffle(train_rows)
    counts = Counter(r["label"] for r in train_rows)
    if args.include_hand and HAND_FILE.exists():
        seen_ids = {row["id"] for row in rows}
        for hand in read_jsonl(HAND_FILE):
            if hand.get("id") not in seen_ids and hand.get("label") in LABELS:
                rows.append(hand)
                seen_ids.add(hand["id"])
    log_data(
        MODEL_NAME,
        train=len(train_rows),
        train_labels=dict(counts),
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
    # Nhãn ít mẫu (not_related) nặng hơn trong hàm mất mát để model không lờ nó đi.
    weights = torch.tensor([len(train_rows) / (len(LABELS) * max(1, counts[label])) for label in LABELS], device=device)
    loss_fn = torch.nn.CrossEntropyLoss(weight=weights)

    def batches(data: list[dict[str, str]], size: int):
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

    def predict(data: list[dict[str, str]]) -> list[list[float]]:
        probs: list[list[float]] = []
        with torch.inference_mode():
            for enc, _ in batches(data, 128):
                probs.extend(torch.softmax(model(**enc).logits.float(), dim=-1).cpu().tolist())
        return probs

    def evaluate() -> dict[str, float | int | None]:
        model.eval()
        probs = predict(eval_rows)
        unsure_top = [max(p) for p in predict(unsure_rows)] if unsure_rows else []
        gold = [label_id[r["label"]] for r in eval_rows]
        preds = [max(range(len(LABELS)), key=p.__getitem__) for p in probs]
        acc = sum(p == g for p, g in zip(preds, gold, strict=True)) / len(gold)
        matrix = Counter((LABELS[g], LABELS[p]) for p, g in zip(preds, gold, strict=True))
        # Dòng = nhãn AI, cột = model.
        log_accuracy(MODEL_NAME, acc, tag="khớp nhãn AI")
        log_confusion(MODEL_NAME, LABELS, matrix)
        metrics = compute_eval_metrics(gold, probs, LABELS)
        # Ngưỡng tự tin: model chỉ tự quyết related / not_related khi đủ chắc, còn lại (kể cả "uncertain") để AI.
        for threshold in (0.6, 0.7, 0.8, 0.9, 0.95):
            decided = [
                (g, p)
                for g, p, pr in zip(gold, preds, probs, strict=True)
                if LABELS[p] != "uncertain" and pr[p] >= threshold
            ]
            if not decided:
                continue
            ok = sum(g == p for g, p in decided) / len(decided)
            neg = [(g, p) for g, p in decided if LABELS[p] == "not_related"]
            neg_prec = sum(g == p for g, p in neg) / len(neg) if neg else float("nan")
            unsure_decided_percent = (
                round(sum(top >= threshold for top in unsure_top) / len(unsure_top) * 100, 1) if unsure_top else None
            )
            logger.info(
                "relevance_eval_threshold",
                threshold=threshold,
                decided_percent=round(len(decided) / len(gold) * 100, 1),
                agreement_percent=round(ok * 100, 1),
                not_related_precision_percent=round(neg_prec * 100, 1) if neg else None,
                not_related_decided=len(neg),
                uncertain_decided_percent=unsure_decided_percent,
                uncertain_total=len(unsure_top),
            )
        model.train()
        return metrics

    optimizer = torch.optim.AdamW(model.parameters(), lr=args.lr, weight_decay=0.01)
    steps = train_steps(args.epochs, len(train_rows), args.batch_size)
    scheduler = warmup_linear_scheduler(torch, optimizer, steps)
    model.train()
    step, started = 0, time.monotonic()
    last_metrics: dict[str, float | int | None] = {}
    for epoch in range(args.epochs):
        rng.shuffle(train_rows)
        for enc, labels in batches(train_rows, args.batch_size):
            loss = loss_fn(model(**enc).logits, labels)
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            optimizer.step()
            scheduler.step()
            optimizer.zero_grad()
            step += 1
            if step % 100 == 0:
                log_progress(MODEL_NAME, epoch, step, steps, loss.item(), started)
        logger.info(
            "finetune_epoch_done", model=MODEL_NAME, epoch=epoch + 1, minutes=round((time.monotonic() - started) / 60)
        )
        last_metrics = evaluate()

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

    if not args.force and not should_promote(last_metrics, current_metrics):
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
    """Chạy trọn quy trình: nạp dữ liệu, tuỳ chọn gán lại nhãn, huấn luyện và đo model.

    Dữ liệu lấy từ file local nếu đã có; truyền ``--refresh-data`` (hoặc chạy lần đầu) thì tải lại.
    Hai bước gán lại nhãn và gộp dữ liệu gắn tay đều tuỳ chọn, chạy trước khi huấn luyện để bộ
    dữ liệu vào model đã sạch nhãn nhiễu.

    Args:
        args: Tham số dòng lệnh đã parse, xem khối ``__main__`` cuối file.

    Returns:
        None. Model lưu xuống đĩa theo ``--out``, hoặc thay model đang chạy khi dùng ``--promote-to``.
    """
    global LABELS

    if args.two_class:
        LABELS = ("related", "not_related")

    if args.refresh_data or not DATA_FILE.exists():
        rows = await download()
    else:
        rows = read_jsonl(DATA_FILE)

    if args.relabel:
        # Bài "uncertain" nhận nhãn AI gán lại khi điểm đủ rõ; điểm lưng chừng vẫn là "uncertain" (không học, chỉ đo).
        relabel = {}

        for line in RELABEL_FILE.read_text(encoding="utf-8").split("\n"):
            if line:
                item = json.loads(line)
                relabel[item["id"]] = item

        moved = Counter()

        for row in rows:
            item = relabel.get(row["id"])

            if row["label"] != "uncertain" or item is None:
                continue

            # score = xác suất bài nói về phim đích (prompt post_relevance), bất kể nhãn.
            score = float(item.get("confidence") or 0)

            if score >= args.relabel_min:
                row["label"] = "related"
            elif score <= 1 - args.relabel_min:
                row["label"] = "not_related"

            moved[row["label"]] += 1

        logger.info("relevance_finetune_relabelled", moved=sum(moved.values()), labels=dict(moved))

    if args.include_hand and HAND_FILE.exists():
        seen_ids = {row["id"] for row in rows}

        for hand in read_jsonl(HAND_FILE):
            if hand.get("id") not in seen_ids and hand.get("label") in LABELS:
                rows.append(hand)
                seen_ids.add(hand["id"])

    log_data(
        MODEL_NAME,
        labelled=len(rows),
        labels=dict(Counter(r["label"] for r in rows)),
        films=len({r["movie_id"] for r in rows}),
    )

    await asyncio.to_thread(train, rows, args)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--per-class", type=int, default=15000, help="tối đa ngần này mẫu mỗi nhãn (mặc định 15000)")
    parser.add_argument(
        "--eval-min-negative", type=int, default=300, help="bộ kiểm tra có ít nhất ngần này bài not_related"
    )
    parser.add_argument("--eval-films", type=int, default=8, help="bộ kiểm tra có ít nhất ngần này phim")
    parser.add_argument("--eval-related", type=int, default=3000, help="lấy mẫu ngần này bài related cho bộ kiểm tra")
    parser.add_argument("--epochs", type=int, default=2)
    parser.add_argument("--batch-size", type=int, default=32)
    parser.add_argument("--lr", type=float, default=2e-5)
    parser.add_argument("--refresh-data", action="store_true")
    parser.add_argument("--two-class", action="store_true", help='chỉ học related / not_related, bỏ bài AI "uncertain"')
    parser.add_argument(
        "--relabel", action="store_true", help="dùng nhãn gán lại của bài uncertain (relevance_relabel.jsonl)"
    )
    parser.add_argument("--relabel-min", type=float, default=0.7, help="độ chắc tối thiểu của nhãn gán lại")
    parser.add_argument("--out", type=Path, default=OUT_DIR)
    parser.add_argument(
        "--promote-to",
        type=Path,
        default=None,
        help="train ra thư mục tạm, đo với model đang chạy trên cùng phim giữ riêng rồi mới thay thế (exit 2 nếu kém hơn)",
    )
    parser.add_argument("--include-hand", action="store_true", help="gộp thêm dữ liệu gắn tay (relevance_hand.jsonl)")
    parser.add_argument("--force", action="store_true", help="ép thay model khi dùng --promote-to")
    try:
        asyncio.run(main(parser.parse_args()))
    except SystemExit as exc:
        sys.exit(exc.code)

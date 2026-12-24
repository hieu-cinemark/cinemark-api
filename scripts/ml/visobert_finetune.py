"""Fine-tune ViSoBERT sentiment bằng chính nhãn AI đã có trong D1 - bản 5CD-AI có sẵn (huấn luyện trên đánh giá
sản phẩm) chỉ khớp ~40% với nhãn của mình trên bình luận phim (đo 2026-10-15: gần như không bao giờ trả neutral, chấm
"positive 1.00" cho câu chê thẳng). Model sau fine-tune lưu ở models/visobert-cinemark/ (không commit), dùng bởi
scripts/jobs/visobert_label.py.

Dữ liệu tải về data/visobert/labeled.jsonl (bình luận thật - chỉ ở máy local, không commit). Bộ kiểm tra là
--eval-size dòng ngẫu nhiên tách riêng trước khi lấy mẫu huấn luyện, giữ đúng phân bố nhãn thật.

Cách dùng:
    python -m scripts.ml.visobert_finetune                      # tải dữ liệu (lần đầu), huấn luyện, đo trên bộ kiểm tra
    python -m scripts.ml.visobert_finetune --per-class 20000 --epochs 2
    python -m scripts.ml.visobert_finetune --refresh-data       # tải lại dữ liệu từ D1
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import time
from collections import Counter
from pathlib import Path

from sqlalchemy import func, select

from app.core.jsonutil import read_jsonl
from app.core.logging import get_logger
from app.repositories.d1.posts.post_filters import MIN_CONTENT_LENGTH
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import comments as comments_table
from scripts.common.torch_runtime import load_tokenizer, pick_device, text_batches, train_steps, warmup_linear_scheduler
from scripts.common.training_log import log_accuracy, log_confusion, log_data, log_progress, log_saved

logger = get_logger(__name__)

ROOT = Path(__file__).resolve().parents[2]
DATA_FILE = ROOT / "data" / "visobert" / "labeled.jsonl"
OUT_DIR = ROOT / "models" / "visobert-cinemark"
BASE_MODEL = "5CD-AI/Vietnamese-Sentiment-visobert"
MODEL_NAME = "sentiment"
LABELS = ("negative", "positive", "neutral")  # đúng thứ tự id2label của BASE_MODEL (NEG, POS, NEU)
MAX_TOKENS = 128
FETCH_PAGE = 10000


async def download() -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    last_id = ""
    while True:
        stmt = (
            select(
                comments_table.c.id,
                comments_table.c.message,
                comments_table.c.sentiment,
            )
            .where(
                comments_table.c.sentiment.in_(LABELS),
                func.length(func.trim(comments_table.c.message)) >= MIN_CONTENT_LENGTH,
                comments_table.c.id > last_id,
                # Không học lại nhãn của chính ViSoBERT / CineSense, cũng không học nhãn luật (sticker/emoji/tag - rule_sentiment).
                func.coalesce(comments_table.c.sentiment_source, "").not_in(("visobert", "cinesense", "rule")),
            )
            .order_by(comments_table.c.id)
            .limit(FETCH_PAGE)
        )
        page = await d1_exec(stmt, timeout=120.0)
        if page is None:
            raise RuntimeError("download_failed")
        if not page:
            break
        rows.extend({"id": r["id"], "text": r["message"], "label": r["sentiment"]} for r in page)
        last_id = page[-1]["id"]
        logger.info("finetune_download_progress", model=MODEL_NAME, rows=len(rows))
    DATA_FILE.parent.mkdir(parents=True, exist_ok=True)
    DATA_FILE.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in rows), encoding="utf-8")
    return rows


def train(rows: list[dict[str, str]], args: argparse.Namespace, unseen_ids: set[str] | None = None) -> None:
    """Fine-tune ViSoBERT cảm xúc bằng nhãn AI đã có trong D1, đánh giá trên tập giữ riêng và lưu model ở
    models/visobert-cinemark/."""
    import torch
    from transformers import AutoModelForSequenceClassification

    rng = random.Random(42)
    rng.shuffle(rows)
    if unseen_ids:
        # Bộ kiểm tra chỉ gồm bình luận model hiện tại chưa từng thấy (gắn nhãn sau lần huấn luyện trước) - để so model
        # cũ và mới công bằng trên cùng một bộ.
        unseen = [r for r in rows if r["id"] in unseen_ids]
        eval_rows = unseen[: args.eval_size]
        eval_ids = {r["id"] for r in eval_rows}
        pool = [r for r in rows if r["id"] not in eval_ids]
    else:
        eval_rows, pool = rows[: args.eval_size], rows[args.eval_size :]
    by_label: dict[str, list[dict[str, str]]] = {label: [] for label in LABELS}
    for row in pool:
        by_label[row["label"]].append(row)
    train_rows = [r for label in LABELS for r in by_label[label][: args.per_class]]
    rng.shuffle(train_rows)
    log_data(
        MODEL_NAME,
        train=len(train_rows),
        train_labels=dict(Counter(r["label"] for r in train_rows)),
        eval=len(eval_rows),
    )

    device = pick_device(torch)
    tokenizer = load_tokenizer(BASE_MODEL)
    model = AutoModelForSequenceClassification.from_pretrained(BASE_MODEL).to(device)
    label_id = {label: i for i, label in enumerate(LABELS)}

    def batches(data: list[dict[str, str]], size: int):
        return text_batches(torch, tokenizer, device, label_id, data, size, MAX_TOKENS)

    def evaluate(model=model) -> float:
        model.eval()
        preds: list[int] = []
        with torch.inference_mode():
            for enc, _ in batches(eval_rows, 128):
                preds.extend(model(**enc).logits.argmax(dim=-1).tolist())
        gold = [label_id[r["label"]] for r in eval_rows]
        acc = sum(p == g for p, g in zip(preds, gold, strict=True)) / len(gold)
        matrix = Counter((LABELS[g], LABELS[p]) for p, g in zip(preds, gold, strict=True))
        log_accuracy(MODEL_NAME, acc)
        log_confusion(MODEL_NAME, ("positive", "neutral", "negative"), matrix)
        model.train()
        return acc

    if OUT_DIR.exists() and args.out != OUT_DIR:
        logger.info("finetune_current_model_eval", model=MODEL_NAME, current=OUT_DIR.name)
        current = AutoModelForSequenceClassification.from_pretrained(OUT_DIR).to(device)
        evaluate(current)
        del current
    logger.info("finetune_before_training", model=MODEL_NAME)
    evaluate()
    optimizer = torch.optim.AdamW(model.parameters(), lr=args.lr, weight_decay=0.01)
    steps = train_steps(args.epochs, len(train_rows), args.batch_size)
    scheduler = warmup_linear_scheduler(torch, optimizer, steps)
    model.train()
    step, started = 0, time.monotonic()
    for epoch in range(args.epochs):
        rng.shuffle(train_rows)
        for enc, labels in batches(train_rows, args.batch_size):
            loss = model(**enc, labels=labels).loss
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            optimizer.step()
            scheduler.step()
            optimizer.zero_grad()
            step += 1
            if step % 100 == 0:
                log_progress(MODEL_NAME, epoch, step, steps, loss.item(), started)
        logger.info("finetune_epoch_done", model=MODEL_NAME, epoch=epoch + 1)
        evaluate()
    args.out.mkdir(parents=True, exist_ok=True)
    model.save_pretrained(args.out)
    tokenizer.save_pretrained(args.out)
    log_saved(MODEL_NAME, args.out)


async def main(args: argparse.Namespace) -> None:
    """Chạy điểm vào của công cụ dòng lệnh."""
    previous_ids: set[str] = set()
    if DATA_FILE.exists():
        previous_ids = {item["id"] for item in read_jsonl(DATA_FILE)}
    if args.refresh_data or not DATA_FILE.exists():
        rows = await download()
    else:
        rows = read_jsonl(DATA_FILE)
    log_data(MODEL_NAME, labelled=len(rows), labels=dict(Counter(r["label"] for r in rows)))
    unseen = {r["id"] for r in rows} - previous_ids if args.refresh_data and previous_ids else None
    if unseen is not None:
        logger.info("finetune_unseen_eval", model=MODEL_NAME, unseen=len(unseen))
    await asyncio.to_thread(train, rows, args, unseen)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--per-class", type=int, default=20000, help="tối đa ngần này mẫu mỗi nhãn (mặc định 20000)")
    parser.add_argument("--eval-size", type=int, default=3000)
    parser.add_argument("--epochs", type=int, default=2)
    parser.add_argument("--batch-size", type=int, default=32)
    parser.add_argument("--lr", type=float, default=2e-5)
    parser.add_argument("--refresh-data", action="store_true")
    parser.add_argument(
        "--out", type=Path, default=OUT_DIR, help="thư mục lưu model (mặc định ghi đè models/visobert-cinemark)"
    )
    asyncio.run(main(parser.parse_args()))

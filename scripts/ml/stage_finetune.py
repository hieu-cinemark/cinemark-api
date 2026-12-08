"""Fine-tune ViSoBERT thành model giai đoạn khán giả (hong / da_xem / khac) từ nhãn Haiku (2026-11-09,
scripts/ml/stage_label_haiku.py -> data/stage/haiku_labels.jsonl). Khởi tạo từ model cảm xúc đã quen bình luận phim
(models/visobert-cinemark), thay đầu phân loại 3 nhãn. Bộ kiểm tra là --eval-size câu giữ riêng. Model lưu ở models/visobert-stage/
(không commit), dùng bởi scripts/jobs/stage_label.py.

    python -m scripts.ml.stage_finetune --epochs 3
"""

from __future__ import annotations

import argparse
import json
import random
import time
from collections import Counter
from pathlib import Path

from app.core.logging import get_logger
from scripts.common.torch_runtime import load_tokenizer, pick_device, text_batches, train_steps, warmup_linear_scheduler
from scripts.common.training_log import log_accuracy, log_confusion, log_data, log_progress, log_saved

logger = get_logger(__name__)

ROOT = Path(__file__).resolve().parents[2]
DATA_FILE = ROOT / "data" / "stage" / "haiku_labels_v2.jsonl"
INIT_MODEL = ROOT / "models" / "visobert-cinemark"
OUT_DIR = ROOT / "models" / "visobert-stage"
LABELS = ("hong", "da_xem", "khac")
MODEL_NAME = "stage"
MAX_TOKENS = 128


def train(rows: list[dict[str, str]], args: argparse.Namespace) -> None:
    """Fine-tune model giai đoạn khán giả (hong / da_xem / khac) từ nhãn Haiku, khởi tạo từ model cảm xúc đã quen bình
    luận phim và thay đầu phân loại 3 nhãn; lưu model sau khi đánh giá trên `--eval-size` câu giữ riêng."""
    import torch
    from transformers import AutoModelForSequenceClassification

    rng = random.Random(42)
    rng.shuffle(rows)
    eval_rows, train_rows = rows[: args.eval_size], rows[args.eval_size :]
    counts = Counter(r["label"] for r in train_rows)
    log_data(
        MODEL_NAME,
        train=len(train_rows),
        train_labels=dict(counts),
        eval=len(eval_rows),
        eval_labels=dict(Counter(r["label"] for r in eval_rows)),
    )

    device = pick_device(torch)
    tokenizer = load_tokenizer(INIT_MODEL)
    model = AutoModelForSequenceClassification.from_pretrained(
        INIT_MODEL,
        num_labels=len(LABELS),
        id2label=dict(enumerate(LABELS)),
        label2id={label: i for i, label in enumerate(LABELS)},
        ignore_mismatched_sizes=True,
    ).to(device)
    label_id = {label: i for i, label in enumerate(LABELS)}
    # "khac" chiếm đa số: cân lớp để model không đoán khac cho mọi câu.
    weights = torch.tensor([len(train_rows) / (len(LABELS) * max(1, counts[label])) for label in LABELS], device=device)
    loss_fn = torch.nn.CrossEntropyLoss(weight=weights)

    def batches(data: list[dict[str, str]], size: int):
        return text_batches(torch, tokenizer, device, label_id, data, size, MAX_TOKENS)

    def evaluate() -> float:
        model.eval()
        preds: list[int] = []
        with torch.inference_mode():
            for enc, _ in batches(eval_rows, 128):
                preds.extend(model(**enc).logits.argmax(dim=-1).tolist())
        gold = [label_id[r["label"]] for r in eval_rows]
        acc = sum(p == g for p, g in zip(preds, gold, strict=True)) / max(1, len(gold))
        matrix = Counter((LABELS[g], LABELS[p]) for p, g in zip(preds, gold, strict=True))
        # Hàng = nhãn Haiku, cột = model.
        log_accuracy(MODEL_NAME, acc)
        log_confusion(MODEL_NAME, LABELS, matrix)
        model.train()
        return acc

    optimizer = torch.optim.AdamW(model.parameters(), lr=args.lr, weight_decay=0.01)
    steps = train_steps(args.epochs, len(train_rows), args.batch_size)
    scheduler = warmup_linear_scheduler(torch, optimizer, steps)
    model.train()
    step, started = 0, time.monotonic()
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
            if step % 50 == 0:
                log_progress(MODEL_NAME, epoch, step, steps, loss.item(), started)
        logger.info("finetune_epoch_done", model=MODEL_NAME, epoch=epoch + 1)
        evaluate()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    model.save_pretrained(OUT_DIR)
    tokenizer.save_pretrained(OUT_DIR)
    log_saved(MODEL_NAME, OUT_DIR)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--eval-size", type=int, default=600)
    parser.add_argument("--epochs", type=int, default=3)
    parser.add_argument("--batch-size", type=int, default=32)
    parser.add_argument("--lr", type=float, default=2e-5)
    args = parser.parse_args()
    rows = [json.loads(line) for line in DATA_FILE.read_text(encoding="utf-8").splitlines() if line.strip()]
    train(rows, args)

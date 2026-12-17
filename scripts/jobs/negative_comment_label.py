"""Gán "Tiêu cực về" (comments.negative_target: film / crew / argument) cho bình luận tiêu cực bằng model
visobert-negtarget (settings.negative_target_model_dir).

    python -m scripts.jobs.negative_comment_label --days 3 --limit 200 --dry-run
    python -m scripts.jobs.negative_comment_label --days 30
"""

from __future__ import annotations

import argparse
import asyncio
import json
from collections import Counter
from pathlib import Path

from sqlalchemy import and_, or_, select, text

from app.clients.databases.d1 import d1_query
from app.core.config import settings
from app.core.logging import get_logger
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import comments as comments_table
from scripts.common.labeling import add_dry_run_argument, chunked, json_update_sql, since_iso
from scripts.common.torch_runtime import load_tokenizer, pick_device

logger = get_logger(__name__)

TO_DB = {
    "Phim": "film",
    "Người làm phim": "crew",
    "Cãi nhau": "argument",
}
MAX_TOKENS = 128
ROOT = Path(__file__).resolve().parents[2]


class NegativeTargetModel:
    """
    Load model một lần, chấm theo batch
    """

    def __init__(self, batch_size: int = 64) -> None:
        """Khởi tạo `NegativeTargetModel`."""
        import torch
        from transformers import AutoModelForSequenceClassification

        self._torch = torch
        self.device = pick_device(torch)
        model_dir = ROOT / settings.negative_target_model_dir
        self.tokenizer = load_tokenizer(model_dir)
        self.model = AutoModelForSequenceClassification.from_pretrained(model_dir).to(self.device).eval()
        self.batch_size = batch_size

    def predict(self, texts: list[str]) -> list[str]:
        torch = self._torch
        out: list[str] = []

        with torch.inference_mode():
            for start in range(0, len(texts), self.batch_size):
                batch = texts[start : start + self.batch_size]
                enc = self.tokenizer(
                    batch,
                    padding=True,
                    truncation=True,
                    max_length=MAX_TOKENS,
                    return_tensors="pt",
                ).to(self.device)

                # Mỗi câu: lấy lớp có điểm cao nhất (số 0/1/2).
                class_ids = self.model(**enc).logits.argmax(dim=-1).tolist()

                for class_id in class_ids:
                    # Số -> tên nhãn lúc train ("Phim") -> mã lưu DB ("film").
                    model_label = self.model.config.id2label[class_id]
                    out.append(TO_DB[model_label])

        return out


async def _save(updates: list[dict[str, str]]) -> None:
    """Ghi negative_target theo từng lô nhỏ 100 dòng để tránh quá tải / timeout D1."""
    sql = json_update_sql(
        "comments",
        "negative_target = j.t",
        {"id": "id", "t": "t"},
    )

    for chunk in chunked(updates, 100):
        result = await d1_query(sql, [json.dumps(chunk)], timeout=60.0)

        if result is None:
            raise SystemExit(f"ghi lỗi {len(chunk)}/{len(updates)} dòng")
        await asyncio.sleep(0.3)


async def run(args: argparse.Namespace) -> None:
    """Bình luận tiêu cực thu trong args.days ngày chưa có nhãn, mới nhất trước, từng trang."""

    model = NegativeTargetModel()
    since = since_iso(args.days)
    totals: Counter[str] = Counter()
    cursor = None
    c = comments_table.alias("c")

    while True:
        # Dấu "+" chặn D1 dùng index trên cột nhãn (bẫy quét cả bảng); để nó đi theo index scraped_at.
        stmt = select(c.c.id, c.c.message, c.c.scraped_at).where(
            text("+c.sentiment = 'negative'"),
            text("+c.negative_target IS NULL"),
            c.c.scraped_at >= since,
        )

        if cursor is not None:
            stmt = stmt.where(
                or_(
                    c.c.scraped_at < cursor[0],
                    and_(c.c.scraped_at == cursor[0], c.c.id < cursor[1]),
                )
            )
        rows = await d1_exec(stmt.order_by(c.c.scraped_at.desc(), c.c.id.desc()).limit(500), timeout=90.0)

        if rows is None:
            raise SystemExit("đọc bình luận lỗi")

        if not rows:
            break
        cursor = (str(rows[-1]["scraped_at"]), str(rows[-1]["id"]))

        texts = []
        for row in rows:
            texts.append(" ".join(str(row["message"] or "").split()))
        labels = await asyncio.to_thread(model.predict, texts)

        updates = []
        for row, label in zip(rows, labels):
            updates.append({"id": row["id"], "t": label})
            totals[label] += 1

        if args.dry_run:
            for index in range(min(20, len(rows))):
                print(labels[index], "|", texts[index][:100])
            break

        await _save(updates)
        # Nghỉ giữa các trang: tránh vượt giới hạn request của Cloudflare (lỗi 429 hôm nay).
        await asyncio.sleep(1)

        if args.limit and sum(totals.values()) >= args.limit:
            break

    logger.info("negative_target_label_done", days=args.days, **totals)


def main() -> None:
    """Chạy điểm vào của công cụ dòng lệnh."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--days", type=float, default=3)
    parser.add_argument("--limit", type=int)
    add_dry_run_argument(parser)
    args = parser.parse_args()
    asyncio.run(run(args))


if __name__ == "__main__":
    main()

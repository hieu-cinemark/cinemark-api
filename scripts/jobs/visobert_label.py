"""Gán nhãn cảm xúc hàng loạt bằng ViSoBERT (5CD-AI/Vietnamese-Sentiment-visobert) chạy ở máy local - không tốn
quota AI, vài trăm câu mỗi giây trên GPU (MPS của Mac M1 / CUDA) hoặc CPU.

Chỉ ghi cột sentiment (+ sentiment_source='visobert', sentiment_confidence) cho dòng sentiment IS NULL và chỉ khi
model đủ chắc (--min-confidence; mặc định 0 = mọi câu khi bình luận không dùng AI - settings.comment_ai_enabled).
Câu model không chắc (khi có ngưỡng) giữ NULL để AI gán. Khía cạnh/giai đoạn
(aspects, audience_stage) không đụng tới: insights_classified_at vẫn NULL nên lượt bổ sung insights của AI
(classify_pending(insights_only=True)) vẫn lấy được các dòng này sau. D1 là remote nên nhãn có hiệu lực ngay.

Cần torch + transformers (không có trong requirements.txt - chỉ cài ở máy chạy script):
    pip install torch transformers

Cách dùng:
    python -m scripts.jobs.visobert_label --eval 3000                 # so với nhãn AI đã có, không ghi gì
    python -m scripts.jobs.visobert_label --dry-run --limit 50        # in thử nhãn, không ghi
    python -m scripts.jobs.visobert_label                              # mọi comment chưa có nhãn, mới nhất trước
    python -m scripts.jobs.visobert_label --table posts --days 30      # nội dung bài liên quan tới phim
    python -m scripts.jobs.visobert_label --table posts --relabel      # model mới gán đè nhãn ViSoBERT cũ
    python -m scripts.jobs.visobert_label --table comments --days 14 --relabel --dry-run   # model bình luận mới, xem thử
    python -m scripts.jobs.visobert_label --table comments --days 14 --relabel             # gán đè nhãn visobert 14 ngày qua
"""

from __future__ import annotations

import argparse
import asyncio
import json
import time
from collections import Counter
from typing import Any

from sqlalchemy import and_, func, literal_column, or_, select, text

from app.ai.tasks.comments.sentiment_rules import rule_sentiment, slang_positive, strip_placeholders
from app.clients.databases.d1 import d1_query
from app.core.config import settings
from app.core.logging import get_logger
from app.ml.visobert import model_dir_for
from app.repositories.d1.posts.post_filters import MIN_CONTENT_LENGTH, relevant_post
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import comments as comments_table
from app.repositories.d1.tables import posts as posts_table
from scripts.common.labeling import (
    add_batch_argument,
    add_dry_run_argument,
    chunked,
    json_update_sql,
    log_preview,
    one_line,
    since_iso,
)
from scripts.common.torch_runtime import load_tokenizer, pick_device

logger = get_logger(__name__)

BASE_MODEL = "5CD-AI/Vietnamese-Sentiment-visobert"
# Bản fine-tune bằng nhãn AI (scripts/ml/visobert_finetune.py) - bản gốc chỉ khớp ~40% trên bình luận phim.
# Thư mục thật theo settings (VISOBERT_MODEL_DIR cho bài đăng, VISOBERT_COMMENT_MODEL_DIR cho bình luận): model_dir_for().
LABELS = {"NEG": "negative", "POS": "positive", "NEU": "neutral"}
SOURCE = "visobert"
# Comment không mang nội dung (rỗng, sticker, emoji, tag tên, tiếng cười - rule_sentiment) ghi nguồn riêng để tách khỏi
# nhãn model/AI khi cần (vd. bỏ khỏi tỉ lệ cảm xúc).
RULE_SOURCE = "rule"
MAX_TOKENS = 256
POST_TEXT_LIMIT = 1200
PAGE_SIZE = 1000
SAVE_CHUNK = 400  # dòng mỗi câu UPDATE: dữ liệu đi qua 1 tham số JSON nên không vướng giới hạn 100 tham số của D1
SAVE_CONCURRENCY = 4


class Classifier:
    def __init__(self, batch_size: int, model: str) -> None:
        """Khởi tạo `Classifier`."""
        import torch
        from transformers import AutoModelForSequenceClassification

        self._torch = torch
        self.device = pick_device(torch)
        self.tokenizer = load_tokenizer(model)
        self.model = AutoModelForSequenceClassification.from_pretrained(model).to(self.device).eval()
        self.name = model
        self.id2label = {int(k): LABELS[v] for k, v in self.model.config.id2label.items()}
        self.batch_size = batch_size

    def predict(self, texts: list[str]) -> list[tuple[str, float]]:
        torch = self._torch
        # Sắp theo độ dài để mỗi lô đệm ít token thừa, rồi trả về đúng thứ tự ban đầu.
        order = sorted(range(len(texts)), key=lambda i: len(texts[i]))
        results: dict[int, tuple[str, float]] = {}
        with torch.inference_mode():
            for start in range(0, len(order), self.batch_size):
                idx = order[start : start + self.batch_size]
                enc = self.tokenizer(
                    [texts[i] for i in idx], padding=True, truncation=True, max_length=MAX_TOKENS, return_tensors="pt"
                ).to(self.device)
                probs = torch.softmax(self.model(**enc).logits.float(), dim=-1).cpu()
                conf, label = probs.max(dim=-1)
                for i, c, lab in zip(idx, conf.tolist(), label.tolist(), strict=True):
                    results[i] = (self.id2label[lab], round(c, 4))
        return [results[i] for i in range(len(texts))]


def _select_stmt(table: str, *, labeled: bool, relabel: bool = False, relabel_other: bool = False):
    """Câu chọn dòng để gán nhãn (SQLAlchemy Core). `relabel`: dòng ViSoBERT đã gán (để model mới gán đè), bỏ qua nhãn
    AI / luật. `relabel_other` (chỉ bài đăng): dòng đã có nhãn từ nguồn KHÁC ViSoBERT (AI cũ) để model gán đè."""
    if table == "posts":
        p = posts_table.alias("p")
        if relabel_other:
            cond = and_(
                p.c.sentiment.is_not(None),
                func.coalesce(literal_column("p.sentiment_source"), "") != SOURCE,
            )
        elif relabel:
            # posts.sentiment_source có trong bảng sinh ra (generated_tables), giữ literal_column như cũ để SQL không đổi.
            cond = literal_column("p.sentiment_source") == SOURCE
        else:
            cond = p.c.sentiment.is_not(None) if labeled else p.c.sentiment.is_(None)
        stmt = select(
            p.c.id,
            p.c.scraped_at,
            func.substr(p.c.content, 1, POST_TEXT_LIMIT).label("message"),
            p.c.sentiment,
        ).where(cond, relevant_post(p), func.length(func.trim(p.c.content)) >= MIN_CONTENT_LENGTH)
        return stmt, p
    c = comments_table.alias("c")
    if relabel:
        # Chỉ nhãn do model gán (AI / tay / luật giữ nguyên). Dấu "+" chặn planner chọn index theo nguồn nhãn - thứ tự
        # theo scraped_at (kèm --days) mới là đường truy cập, tránh quét cả bảng.
        return (
            select(c.c.id, c.c.scraped_at, c.c.message, c.c.sentiment).where(text(f"+c.sentiment_source = '{SOURCE}'")),
            c,
        )
    cond = c.c.sentiment.is_not(None) if labeled else c.c.sentiment.is_(None)
    if labeled:
        stmt = select(c.c.id, c.c.scraped_at, c.c.message, c.c.sentiment).where(
            cond, func.length(func.trim(c.c.message)) >= MIN_CONTENT_LENGTH
        )
    else:
        # Lấy cả comment ngắn/rỗng (19/10/2026: 184k comment < MIN_CONTENT_LENGTH ký tự NULL mãi vì không lượt gán nào lấy
        # chúng): rule_sentiment gán phần không có nội dung, phần có chữ ("hay mà", "đã quá") để model.
        stmt = select(c.c.id, c.c.scraped_at, c.c.message, c.c.sentiment).where(cond)
    return stmt, c


async def _select(
    table: str,
    limit: int,
    cursor: tuple[str, str] | None,
    since: str | None,
    platform: str | None,
    relabel: bool = False,
    classified_before: str | None = None,
    relabel_other: bool = False,
) -> list[dict[str, Any]]:
    """Một trang dòng chưa có nhãn (hoặc nhãn ViSoBERT khi `relabel`), mới nhất trước, sau con trỏ (scraped_at, id) của
    trang trước - câu model không chắc vẫn NULL nên không thể chỉ chọn lại "sentiment IS NULL" từ đầu (mỗi trang sẽ
    đọc lại mọi câu đã bỏ qua)."""
    stmt, alias = _select_stmt(table, labeled=False, relabel=relabel, relabel_other=relabel_other)
    if cursor:
        stmt = stmt.where(
            or_(
                alias.c.scraped_at < cursor[0],
                and_(alias.c.scraped_at == cursor[0], alias.c.id < cursor[1]),
            )
        )
    if since:
        stmt = stmt.where(alias.c.scraped_at >= since)
    if platform:
        stmt = stmt.where(alias.c.platform == platform)
    if classified_before:
        # Chạy tiếp một lượt --relabel đã dừng: bỏ dòng lượt đó đã gán (sentiment_classified_at = CURRENT_TIMESTAMP).
        stmt = stmt.where(alias.c.sentiment_classified_at < classified_before)
    stmt = stmt.order_by(alias.c.scraped_at.desc(), alias.c.id.desc()).limit(limit)
    rows = await d1_exec(stmt, timeout=90.0)
    if rows is None:
        raise RuntimeError("visobert_select_failed")
    return rows


async def _save(
    table: str,
    labels: dict[str, tuple[str, float]],
    source: str = SOURCE,
    *,
    relabel: bool = False,
    relabel_other: bool = False,
) -> int:
    """Một câu UPDATE cho cả khối qua json_each - chỉ dòng vẫn còn sentiment IS NULL (AI ghi trước thì giữ); với
    `relabel` chỉ dòng vẫn mang nhãn ViSoBERT (AI / luật ghi đè trong lúc chạy thì giữ)."""
    if not labels:
        return 0
    if relabel_other:
        guard = f"+{table}.sentiment IS NOT NULL"
    elif relabel:
        guard = f"+{table}.sentiment_source = '{SOURCE}'"
    else:
        guard = f"+{table}.sentiment IS NULL"
    payload = json.dumps([{"id": cid, "s": s, "c": c} for cid, (s, c) in labels.items()])
    # UPDATE ... FROM json_each: tra từng dòng theo khoá chính. Bản cũ (subquery tương quan + "sentiment IS NULL") để
    # planner chọn index sentiment - quét mọi dòng chưa có nhãn (~470k) mỗi câu, 4-5 giây, làm D1 nghẽn (19/10/2026).
    # Dấu "+" chặn index trên sentiment.
    result = await d1_query(
        json_update_sql(
            table,
            f"sentiment = j.s, sentiment_confidence = j.c, sentiment_source = '{source}', "
            "sentiment_classified_at = CURRENT_TIMESTAMP",
            {"id": "id", "s": "s", "c": "c"},
            guard,
        ),
        [payload],
        timeout=60.0,
    )
    if result is None:
        logger.warning("visobert_save_failed", table=table, count=len(labels))
        return 0
    return len(labels)


async def evaluate(clf: Classifier, table: str, n: int) -> None:
    """So với nhãn đã có (AI, sentiment_source khác visobert): độ khớp theo từng ngưỡng tin cậy + ma trận nhầm."""
    cols = {row.get("name") for row in await d1_query(f"PRAGMA table_info({table})") or []}
    stmt, alias = _select_stmt(table, labeled=True)
    if "sentiment_source" in cols:
        stmt = stmt.where(func.coalesce(alias.c.sentiment_source, "") != SOURCE)
    rows = await d1_exec(stmt.order_by(func.random()).limit(n), timeout=120.0)
    rows = [r for r in rows or [] if r.get("sentiment") in LABELS.values()]
    started = time.monotonic()
    preds = clf.predict([r["message"] for r in rows])
    elapsed = time.monotonic() - started
    logger.info(
        "visobert_eval_summary",
        rows=len(rows),
        seconds=round(elapsed, 1),
        sentences_per_second=round(len(rows) / max(elapsed, 1e-6)),
        device=clf.device,
        old_labels=dict(Counter(r["sentiment"] for r in rows)),
        visobert_labels=dict(Counter(p for p, _ in preds)),
    )
    for threshold in (0.0, 0.6, 0.7, 0.8, 0.9, 0.95):
        kept = [(r["sentiment"], p) for r, (p, c) in zip(rows, preds, strict=True) if c >= threshold]
        if kept:
            agree = sum(a == b for a, b in kept) / len(kept)
            logger.info(
                "visobert_eval_threshold",
                threshold=threshold,
                coverage_percent=round(len(kept) / len(rows) * 100, 1),
                agreement_percent=round(agree * 100, 1),
            )
    sentiments = ("positive", "neutral", "negative")
    matrix = Counter((r["sentiment"], p) for r, (p, _) in zip(rows, preds, strict=True))
    # Hàng = nhãn cũ, cột = ViSoBERT.
    for old_label in sentiments:
        logger.info(
            "visobert_eval_matrix_row",
            old_label=old_label,
            **{new_label: matrix[(old_label, new_label)] for new_label in sentiments},
        )


async def run(args: argparse.Namespace) -> None:
    """Gán cảm xúc hàng loạt bằng ViSoBERT chạy tại máy cho dòng `sentiment IS NULL`, chỉ ghi khi model đủ chắc
    (`--min-conf`) cùng `sentiment_source='visobert'`."""
    # Bình luận dùng model bình luận (VISOBERT_COMMENT_MODEL_DIR, trống thì chung model bài đăng); bài đăng dùng VISOBERT_MODEL_DIR.
    default_dir = model_dir_for("comment" if args.table == "comments" else "post")
    if args.model is None and not default_dir.exists() and not args.eval:
        raise SystemExit("Chưa có model fine-tune - chạy python -m scripts.ml.visobert_finetune trước (hoặc --model).")
    clf = Classifier(args.batch_size, args.model or (str(default_dir) if default_dir.exists() else BASE_MODEL))
    logger.info("visobert_model", model=clf.name, device=clf.device)
    if args.eval:
        await evaluate(clf, args.table, args.eval)
        return
    since = since_iso(args.days)
    totals: Counter[str] = Counter()
    cursor: tuple[str, str] | None = None
    sem = asyncio.Semaphore(max(1, args.save_concurrency))
    pending: list[asyncio.Task[int]] = []
    started = time.monotonic()

    async def save_chunk(chunk: dict[str, tuple[str, float]], source: str = SOURCE) -> int:
        """Lưu `chunk`."""
        async with sem:
            return await _save(args.table, chunk, source, relabel=args.relabel, relabel_other=args.relabel_other)

    while args.limit is None or totals["selected"] < args.limit:
        page = PAGE_SIZE if args.limit is None else min(PAGE_SIZE, args.limit - totals["selected"])
        rows = await _select(
            args.table,
            page,
            cursor,
            since,
            args.platform,
            relabel=args.relabel,
            classified_before=args.classified_before,
            relabel_other=args.relabel_other,
        )
        if not rows:
            break
        cursor = (str(rows[-1]["scraped_at"] or ""), str(rows[-1]["id"]))
        totals["selected"] += len(rows)
        ruled: dict[str, tuple[str, float]] = {}
        if args.table == "comments":
            for row in rows:
                if (label := rule_sentiment(row.get("message"))) is not None:
                    ruled[row["id"]] = (label, 1.0)
            totals["rule"] += len(ruled)
        model_rows = [row for row in rows if row["id"] not in ruled]
        preds = await asyncio.to_thread(clf.predict, [strip_placeholders(row["message"]) for row in model_rows])
        confident: dict[str, tuple[str, float]] = {}
        for row, (label, conf) in zip(model_rows, preds, strict=True):
            if label == "negative" and slang_positive(row.get("message")):
                label = "positive"  # tiếng lóng khen ("t gãy khúc này") model đọc thành chê
            if conf >= args.min_confidence:
                confident[row["id"]] = (label, conf)
                totals[label] += 1
            else:
                totals["low_confidence"] += 1  # để AI
        if args.dry_run:
            pred_by_id = {row["id"]: pred for row, pred in zip(model_rows, preds, strict=True)}
            preview = []
            for row in rows:
                label, conf = ruled.get(row["id"]) or pred_by_id[row["id"]]
                tag = "rule" if row["id"] in ruled else f"{conf:.2f}"
                preview.append({"label": label, "confidence": tag, "message": one_line(row["message"], 110)})
            log_preview("visobert_label", preview, limit=50)
            break
        for source, labels in ((SOURCE, confident), (RULE_SOURCE, ruled)):
            for chunk in chunked(list(labels.items()), SAVE_CHUNK):
                pending.append(asyncio.create_task(save_chunk(dict(chunk), source)))
        # Không để quá nhiều câu UPDATE chờ: lô kế tiếp chọn lại sentiment IS NULL nên phải ghi xong trước.
        totals["saved"] += sum(await asyncio.gather(*pending))
        pending.clear()
        elapsed = max(time.monotonic() - started, 1)
        logger.info(
            "visobert_label_page",
            table=args.table,
            page=len(rows),
            totals=dict(totals),
            per_minute=round(totals["saved"] / elapsed * 60),
        )
        if totals["saved"] == 0 and totals["selected"] >= PAGE_SIZE * 2:
            logger.error("visobert_label_nothing_saved", hint="D1 lỗi hoặc mọi câu dưới ngưỡng tin cậy")
            break
    logger.info(
        "visobert_label_finished",
        table=args.table,
        **totals,
        dry_run=args.dry_run,
        minutes=round((time.monotonic() - started) / 60, 1),
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--table", choices=("comments", "posts"), default="comments")
    parser.add_argument(
        "--model", help="đường dẫn/tên model (mặc định theo VISOBERT_COMMENT_MODEL_DIR / VISOBERT_MODEL_DIR)"
    )
    parser.add_argument("--eval", type=int, metavar="N", help="so N dòng đã có nhãn với ViSoBERT, không ghi gì")
    # 0.7 từ 19/10/2026 (model fine-tune lại trên 94k nhãn): trên 3.000 nhãn AI model chưa thấy, 0.7 phủ 94.9% khớp
    # 96.6% - ngang model cũ ở 0.85 (phủ 84.5%, khớp 97.0%).
    parser.add_argument(
        "--min-confidence",
        type=float,
        default=None,
        help="chỉ ghi khi model chắc từ mức này (mặc định 0 khi bình luận không dùng AI - settings.comment_ai_enabled; "
        "không thì 0.7)",
    )
    add_batch_argument(parser, 64)
    parser.add_argument("--days", type=float, help="chỉ dòng thu thập trong N ngày gần nhất")
    parser.add_argument("--platform", help="chỉ một nền tảng (facebook/threads/tiktok)")
    parser.add_argument("--limit", type=int, help="tối đa ngần này dòng lượt này")
    add_dry_run_argument(parser, "gán nhãn một trang và log ra, không ghi")
    # 29/11/2026: thay model (v3 học thêm 5.600 bài đăng) - gán lại tại chỗ, không xoá nhãn trước nên dashboard không
    # có lúc trống. Câu model mới không đủ chắc thì giữ nhãn cũ.
    parser.add_argument(
        "--relabel", action="store_true", help="gán đè dòng sentiment_source='visobert' bằng model hiện tại"
    )
    # 07/12/2026: người dùng muốn model (v4) gán đè cả nhãn cũ của AI (Bee/Jev) cho bài đăng.
    parser.add_argument(
        "--relabel-other",
        action="store_true",
        help="chỉ bài đăng: gán đè dòng có nhãn từ nguồn khác ViSoBERT (AI cũ); câu model không đủ chắc thì giữ nhãn cũ",
    )
    parser.add_argument(
        "--classified-before",
        metavar="'YYYY-MM-DD HH:MM:SS'",
        help="chỉ dòng gán trước mốc này (UTC) - chạy tiếp một lượt --relabel đã dừng",
    )
    # 4 câu UPDATE song song làm D1 quá tải kéo dài khi gán lại ~20k comment/phút (29/11/2026); 1 = nhẹ cho ingest.
    parser.add_argument("--save-concurrency", type=int, default=SAVE_CONCURRENCY)
    args = parser.parse_args()
    if args.relabel_other and args.table != "posts":
        parser.error("--relabel-other chỉ dùng cho --table posts")
    if args.relabel and args.table == "comments" and not args.days and not args.limit:
        parser.error("--relabel cho bình luận cần --days (hoặc --limit) để không quét cả bảng")
    if args.min_confidence is None:
        args.min_confidence = settings.visobert_min_confidence if settings.comment_ai_enabled else 0.0
    asyncio.run(run(args))

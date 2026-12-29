"""Gán giai đoạn khán giả (audience_stage: hong / da_xem / khac) cho bình luận của một phim bằng model local
models/visobert-stage (scripts/ml/stage_finetune.py), 2026-11-09. Thay nhãn của AI cũ đã ngừng từ 21/10 - khối "Từ hóng thành
đã xem" của Social Topic đọc cột này qua movie_comment_daily_v2.

- Bình luận chỉ có tag / icon (rule_sentiment) bỏ qua: ingest đã gán hong cho bình luận mới, bình luận cũ đã backfill một lần.
- Bình luận đăng trước mốc có thể đã xem (00:00 VN ngày chiếu sớm; không có thì ngày khởi chiếu - 3 ngày; phim không có
  ngày nào thì không có mốc) không thể là đã xem phim này: da_xem -> khac (app.ai.domain.aspects.watched_from / clamp_stage).
- Đọc theo từng nhóm bài (index post_id). Ghi đè nhãn cũ của AI.
- --days (16/11/2026, chạy cùng timer cinemark-aspects trên VPS): bình luận thu trong N ngày gần nhất chưa qua model
  (stage_source IS NULL) của bài liên quan. Trước đó job chỉ chạy tay theo phim nên từ 09/11 bình luận mới đều mang "khac"
  (nhãn mặc định của ViSoBERT cảm xúc) và khối hóng -> đã xem gần như trống. Mỗi dòng đã xét ghi stage_source ('model',
  hoặc 'rule' với bình luận chỉ tag / icon - giữ nhãn hong) để lượt sau không chọn lại.

    python -m scripts.jobs.stage_label --movie-id <id> --dry-run
    python -m scripts.jobs.stage_label --movie-id <id>
    python -m scripts.jobs.stage_label --days 3                 # timer (mỗi 30 phút): bình luận 3 ngày qua chưa xét
    python -m scripts.jobs.stage_label --days 10                # bù khoảng trống
    python -m scripts.jobs.stage_label --days 14 --relabel --dry-run   # model mới gán đè nhãn model cũ (stage_source='model')

Thư mục model lấy từ STAGE_MODEL_DIR (settings.stage_model_dir, mặc định models/visobert-stage).
"""

from __future__ import annotations

import argparse
import asyncio
import json
from collections import Counter
from datetime import datetime
from pathlib import Path

from sqlalchemy import and_, func, or_, select, text

from app.ai.domain.aspects import clamp_stage, watched_from
from app.ai.tasks.comments.sentiment_rules import rule_sentiment, strip_placeholders, with_parent_context
from app.clients.databases.d1 import d1_query
from app.core.config import settings
from app.core.logging import get_logger
from app.repositories.d1.posts.post_filters import relevant_post
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import comments as comments_table
from app.repositories.d1.tables import movie_measure_settings, movies
from app.repositories.d1.tables import posts as posts_table
from scripts.common.labeling import (
    add_batch_argument,
    add_dry_run_argument,
    json_update_sql,
    log_preview,
    one_line,
    since_iso,
)
from scripts.common.torch_runtime import load_tokenizer, pick_device

logger = get_logger(__name__)

ROOT = Path(__file__).resolve().parents[2]
LABELS = ("hong", "da_xem", "khac")
POST_CHUNK = 40
MAX_TOKENS = 128


def stage_model_dir() -> Path:
    """Thư mục model giai đoạn theo `settings.stage_model_dir` (STAGE_MODEL_DIR); đường dẫn tương đối tính từ gốc repo."""
    path = Path(settings.stage_model_dir)

    if path.is_absolute():
        return path

    return ROOT / path


class StageModel:
    def __init__(self, batch_size: int = 64) -> None:
        """Khởi tạo `StageModel`."""
        import torch
        from transformers import AutoModelForSequenceClassification

        self._torch = torch
        self.device = pick_device(torch)
        model_dir = stage_model_dir()
        self.tokenizer = load_tokenizer(model_dir)
        self.model = AutoModelForSequenceClassification.from_pretrained(model_dir).to(self.device).eval()
        self.batch_size = batch_size

    def predict(self, texts: list[str]) -> list[str]:
        torch = self._torch
        out: list[str] = []
        with torch.inference_mode():
            for start in range(0, len(texts), self.batch_size):
                enc = self.tokenizer(
                    texts[start : start + self.batch_size],
                    padding=True,
                    truncation=True,
                    max_length=MAX_TOKENS,
                    return_tensors="pt",
                ).to(self.device)
                out.extend(LABELS[i] for i in self.model(**enc).logits.argmax(dim=-1).tolist())
        return out


async def premiere_start(movie_id: str) -> datetime | None:
    """Mốc có thể đã xem (UTC) của một phim; None khi phim không có ngày nào.

    Args:
        movie_id: Mã định danh phim.
    """
    m, s = movies.alias("m"), movie_measure_settings.alias("s")
    rows = await d1_exec(
        select(func.nullif(s.c.premiere_date, "").label("premiere_date"), m.c.released_at)
        .select_from(m.outerjoin(s, s.c.movie_id == m.c.id))
        .where(m.c.id == movie_id),
        quiet=True,
    )
    row = (rows or [{}])[0]
    return watched_from(row.get("premiere_date"), row.get("released_at"))


async def _premiere_starts() -> dict[str, datetime | None]:
    """movie_id -> mốc có thể đã xem (UTC) của mọi phim; None khi phim không có ngày nào (da_xem -> khac)."""
    m, s = movies.alias("m"), movie_measure_settings.alias("s")
    rows = await d1_exec(
        select(m.c.id, func.nullif(s.c.premiere_date, "").label("premiere_date"), m.c.released_at).select_from(
            m.outerjoin(s, s.c.movie_id == m.c.id)
        ),
        quiet=True,
    )
    return {row["id"]: watched_from(row.get("premiere_date"), row.get("released_at")) for row in rows or []}


async def _save(updates: list[dict[str, str | None]]) -> None:
    """Ghi nhãn + stage_source. s = None: giữ nhãn hiện có (bình luận tag / icon), chỉ đánh dấu đã xét."""
    result = await d1_query(
        json_update_sql(
            "comments",
            "audience_stage = COALESCE(j.s, comments.audience_stage), stage_source = j.src",
            {"id": "id", "s": "s", "src": "src"},
        ),
        [json.dumps(updates)],
        timeout=60.0,
    )
    if result is None:
        raise SystemExit(f"ghi lỗi {len(updates)} dòng")


async def run_recent(args: argparse.Namespace) -> None:
    """Bình luận thu trong args.days ngày chưa qua model, mới nhất trước, từng trang (scraped_at, id)."""
    model = StageModel(batch_size=args.batch_size)
    starts = await _premiere_starts()
    since = since_iso(args.days)
    totals: Counter[str] = Counter()
    cursor: tuple[str, str] | None = None
    # --relabel: chỉ dòng model cũ đã gán (stage_source='model'); nhãn luật / AI giữ nguyên. Không cờ: dòng chưa xét.
    stage_guard = text("+c.stage_source = 'model'") if args.relabel else text("+c.stage_source IS NULL")
    while True:
        c, par, p = comments_table.alias("c"), comments_table.alias("par"), posts_table.alias("p")
        # Dấu "+" chặn planner dùng index trên cột nhãn (bẫy full scan của D1, xem aspect_label.pending_sql).
        stmt = (
            select(
                c.c.id, c.c.message, c.c.posted_at, c.c.scraped_at, p.c.movie_id, par.c.message.label("parent_message")
            )
            .select_from(
                c.join(p, p.c.id == c.c.post_id).outerjoin(
                    par, and_(par.c.platform == c.c.platform, par.c.external_id == c.c.parent_external_id)
                )
            )
            .where(stage_guard, c.c.scraped_at >= since, relevant_post(p))
        )
        if cursor:
            stmt = stmt.where(or_(c.c.scraped_at < cursor[0], and_(c.c.scraped_at == cursor[0], c.c.id < cursor[1])))
        rows = await d1_exec(stmt.order_by(c.c.scraped_at.desc(), c.c.id.desc()).limit(args.page_size), timeout=90.0)
        if rows is None:
            raise SystemExit("đọc bình luận lỗi")
        if not rows:
            break
        cursor = (str(rows[-1]["scraped_at"] or ""), str(rows[-1]["id"]))
        ruled = [r for r in rows if rule_sentiment(r.get("message")) is not None]
        todo = [r for r in rows if rule_sentiment(r.get("message")) is None]
        preds = (
            await asyncio.to_thread(
                model.predict,
                [strip_placeholders(with_parent_context(r["message"], r.get("parent_message"))) for r in todo],
            )
            if todo
            else []
        )
        updates: list[dict[str, str | None]] = [{"id": r["id"], "s": None, "src": "rule"} for r in ruled]
        totals["rule"] += len(ruled)
        for row, stage in zip(todo, preds, strict=True):
            movie = str(row.get("movie_id") or "")
            if movie in starts and (clamped := clamp_stage(stage, row.get("posted_at"), starts[movie])) != stage:
                stage = clamped
                totals["truoc_chieu_som"] += 1
            totals[stage] += 1
            updates.append({"id": row["id"], "s": stage, "src": "model"})
        if args.dry_run:
            log_preview(
                "stage_label",
                [
                    {"stage": item["s"], "message": one_line(row["message"])}
                    for row, item in zip(todo, updates[len(ruled) :], strict=True)
                ],
            )
            break
        await _save(updates)
    logger.info("stage_label_recent_done", days=args.days, **totals)


async def run(args: argparse.Namespace) -> None:
    """Gán `audience_stage` (hong / da_xem / khac) cho bình luận của một phim bằng model local visobert-stage; bình
    luận chỉ có tag/icon do luật xử lý."""
    if args.days:
        await run_recent(args)
        return
    model = StageModel()
    start = await premiere_start(args.movie_id)
    post_rows = await d1_exec(
        select(posts_table.c.id).where(posts_table.c.movie_id == args.movie_id), timeout=90.0, quiet=True
    )
    post_ids = [row["id"] for row in post_rows or []]
    totals: Counter[str] = Counter()
    for i in range(0, len(post_ids), POST_CHUNK):
        chunk = post_ids[i : i + POST_CHUNK]
        c = comments_table.alias("c")
        par = comments_table.alias("par")
        rows = await d1_exec(
            select(
                c.c.id,
                c.c.message,
                c.c.posted_at,
                par.c.message.label("parent_message"),
            )
            .select_from(
                c.outerjoin(par, and_(par.c.platform == c.c.platform, par.c.external_id == c.c.parent_external_id))
            )
            .where(c.c.post_id.in_(chunk)),
            timeout=90.0,
            quiet=True,
        )
        rows = [row for row in rows or [] if rule_sentiment(row.get("message")) is None]
        if not rows:
            continue
        preds = await asyncio.to_thread(
            model.predict,
            [strip_placeholders(with_parent_context(r["message"], r.get("parent_message"))) for r in rows],
        )
        updates = []
        for row, stage in zip(rows, preds, strict=True):
            if (clamped := clamp_stage(stage, row.get("posted_at"), start)) != stage:
                stage = clamped
                totals["truoc_chieu_som"] += 1
            totals[stage] += 1
            updates.append({"id": row["id"], "s": stage})
        if args.dry_run:
            log_preview(
                "stage_label",
                [
                    {"stage": item["s"], "message": one_line(row["message"])}
                    for row, item in zip(rows, updates, strict=True)
                ],
            )
            break
        # Giữ SQL thuần: UPDATE ... FROM json_each - SQLAlchemy dựng câu này dài dòng và khó đọc.
        await _save([{**item, "src": "model"} for item in updates])
    logger.info("stage_label_movie_done", movie_id=args.movie_id, **totals)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--movie-id")
    target.add_argument("--days", type=float, help="bình luận thu trong N ngày gần nhất chưa qua model (timer)")
    add_dry_run_argument(parser, "gán thử và log ra, không ghi")
    add_batch_argument(parser, 32)
    parser.add_argument("--page-size", type=int, default=500)
    parser.add_argument(
        "--relabel",
        action="store_true",
        help="chỉ với --days: gán đè dòng stage_source='model' bằng model hiện tại (STAGE_MODEL_DIR)",
    )
    args = parser.parse_args()
    if args.relabel and not args.days:
        parser.error("--relabel cần --days")
    asyncio.run(run(args))

"""Gán khía cạnh (cột aspects, dạng ["key:+", "key:-"] - app/ai/domain/aspects.py) cho comment bằng model ViSoBERT nhiều nhãn
đã fine-tune (scripts/ml/aspect_finetune.py) - dữ liệu cho Review Angles: xếp hạng các góc được nhắc tới của phim.

Từ 23/10/2026 comment không còn qua AI nên gần như không comment mới nào có khía cạnh. Model này thay phần đó, chạy ở máy
(VPS: systemd timer deploy/systemd/cinemark-aspects.*). Ngưỡng từng nhãn = count_thresholds (chọn để SỐ ĐẾM sát thực tế:
thứ hạng khía cạnh khớp nhãn thật 0,95 trên tập test - xem aspect_finetune --calibrate).

Mặc định chỉ ghi dòng aspects IS NULL (không đè nhãn AI cũ), kèm aspects_source='model'; --reprocess-ai gán lại cả dòng chưa qua model. Comment không mang nội dung (sticker,
emoji, tag tên - rule_sentiment) hoặc không có khía cạnh nào được ghi [] để lượt sau không chọn lại.

Cần torch + transformers (requirements-ml.txt) và thư mục model ở models/visobert-aspects (không có trong git).

Cách dùng:
    python -m scripts.jobs.aspect_label --dry-run --limit 50     # in thử, không ghi
    python -m scripts.jobs.aspect_label --days 0.25              # comment thu trong 6 giờ qua (timer)
    python -m scripts.jobs.aspect_label --table posts --days 30  # nội dung bài liên quan tới phim
    python -m scripts.jobs.aspect_label --days 30 --reprocess-ai  # cả comment mang nhãn AI cũ hoặc [] chưa qua model
    python -m scripts.jobs.aspect_label --days 30 --relabel-model # gán lại cả dòng model cũ đã gán (sau khi thay model)
"""

from __future__ import annotations

import argparse
import asyncio
import json
import time
from collections import Counter
from pathlib import Path
from typing import Any

from sqlalchemy import and_, func, or_, select, text

from app.ai.tasks.sentiment_rules import rule_sentiment, slang_positive, with_parent_context
from app.clients.d1 import d1_query
from app.core.logging import get_logger
from app.repositories.d1.post_filters import relevant_post
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import comments as comments_table
from app.repositories.d1.tables import posts as posts_table

logger = get_logger(__name__)

MODEL_DIR = Path(__file__).resolve().parents[2] / "models" / "visobert-aspects"
SOURCE = "model"
MAX_TOKENS = 128  # bằng lúc train
POST_TEXT_LIMIT = 1200
PAGE_SIZE = 1000
SAVE_CHUNK = 400  # dòng mỗi câu UPDATE: dữ liệu đi qua 1 tham số JSON (giới hạn 100 tham số của D1)
SAVE_CONCURRENCY = 4


class AspectModel:
    def __init__(self, model_dir: Path, batch_size: int) -> None:
        import torch
        from transformers import AutoModelForSequenceClassification, PreTrainedTokenizerFast

        self._torch = torch
        self.device = "cuda" if torch.cuda.is_available() else "mps" if torch.backends.mps.is_available() else "cpu"
        # AutoTokenizer của transformers 5 nạp hỏng tokenizer XLM-R của ViSoBERT (xem scripts/jobs/visobert_label.py).
        self.tokenizer = PreTrainedTokenizerFast.from_pretrained(model_dir)
        self.model = AutoModelForSequenceClassification.from_pretrained(model_dir).to(self.device).eval()
        meta = json.loads((model_dir / "aspect_labels.json").read_text())
        self.labels: list[str] = meta["labels"]
        thresholds = meta.get("count_thresholds") or meta["results"][-1]["thresholds"]
        self.thresholds = torch.tensor([thresholds[label] for label in self.labels])
        self.batch_size = batch_size

    def predict(self, texts: list[str]) -> list[list[str]]:
        torch = self._torch
        order = sorted(range(len(texts)), key=lambda i: len(texts[i]))  # lô cùng độ dài -> ít token đệm
        results: dict[int, list[str]] = {}
        with torch.inference_mode():
            for start in range(0, len(order), self.batch_size):
                idx = order[start : start + self.batch_size]
                enc = self.tokenizer(
                    [texts[i] for i in idx], padding=True, truncation=True, max_length=MAX_TOKENS, return_tensors="pt"
                ).to(self.device)
                hits = torch.sigmoid(self.model(**enc).logits.float()).cpu() >= self.thresholds
                for i, row in zip(idx, hits.tolist(), strict=True):
                    results[i] = [label for label, on in zip(self.labels, row, strict=True) if on]
        return [results[i] for i in range(len(texts))]


async def _ensure_columns(table: str) -> None:
    cols = {row.get("name") for row in await d1_query(f"PRAGMA table_info({table})") or []}
    if "aspects_source" not in cols:
        await d1_query(f"ALTER TABLE {table} ADD COLUMN aspects_source TEXT", quiet=True)
        logger.info("aspect_column_added", table=table, column="aspects_source")


def pending_sql(alias: str, reprocess_empty: bool | str) -> str:
    """Dòng cần gán. reprocess_empty: mọi dòng chưa qua model (05/11/2026: ~80% comment của Chị Chị Em Em 3 mang [] từ lượt AI cũ nên
    chưa có chủ đề; nhãn AI cũ cũng sai nhiều, vd. khen ngoại hình diễn viên thành "thông điệp"). Dấu "+" chặn planner dùng index
    trên aspects, xem _save. reprocess_empty="model": cả dòng model cũ đã gán (sau khi thay model)."""
    if reprocess_empty == "model":
        return f"(+{alias}.aspects IS NULL OR +{alias}.aspects_source IS NULL OR +{alias}.aspects_source = '{SOURCE}')"
    if not reprocess_empty:
        return f"+{alias}.aspects IS NULL"
    return f"(+{alias}.aspects IS NULL OR +{alias}.aspects_source IS NULL)"


# 02/12/2026: index một phần chỉ chứa dòng chưa qua model (D1 insights: câu chọn trang đọc tới 1,46 triệu dòng đã gán / 3-11 giây,
# 659 triệu dòng đọc một ngày khi chạy bù - bình luận chưa gán đầu tiên nằm sau cả tháng 11 đã gán). Index tự co lại khi dòng được
# gán. Câu chọn phải viết điều kiện KHÔNG có dấu "+" thì SQLite mới dùng được index một phần; câu UPDATE (_save) vẫn giữ "+".
PENDING_INDEX_SQL = (
    "CREATE INDEX IF NOT EXISTS idx_comments_aspect_pending ON comments (scraped_at DESC, id DESC) "
    "WHERE aspects IS NULL OR aspects_source IS NULL"
)


def pending_select_sql(alias: str, reprocess_empty: bool | str) -> str:
    """Điều kiện chọn trang bình luận chờ gán: --reprocess-ai (timer) khớp đúng idx_comments_aspect_pending; chế độ khác như cũ."""
    if reprocess_empty is True:
        return f"({alias}.aspects IS NULL OR {alias}.aspects_source IS NULL)"
    return pending_sql(alias, reprocess_empty)


async def _select(
    table: str,
    limit: int,
    cursor: tuple[str, str] | None,
    since: str | None,
    reprocess_empty: bool | str = False,
) -> list[dict[str, Any]]:
    """Một trang dòng chưa có khía cạnh, mới nhất trước, sau con trỏ (scraped_at, id) của trang trước."""
    if table == "posts":
        p = posts_table.alias("p")
        stmt = select(
            p.c.id,
            p.c.scraped_at,
            func.substr(p.c.content, 1, POST_TEXT_LIMIT).label("message"),
        ).where(text(pending_sql("p", reprocess_empty)), relevant_post(p))
        alias = p
    else:
        c = comments_table.alias("c")
        par = comments_table.alias("par")
        stmt = (
            select(
                c.c.id,
                c.c.scraped_at,
                c.c.message,
                par.c.message.label("parent_message"),
            )
            .select_from(
                c.outerjoin(par, and_(par.c.platform == c.c.platform, par.c.external_id == c.c.parent_external_id))
            )
            .where(text(pending_select_sql("c", reprocess_empty)))
        )
        alias = c
    if cursor:
        stmt = stmt.where(
            or_(
                alias.c.scraped_at < cursor[0],
                and_(alias.c.scraped_at == cursor[0], alias.c.id < cursor[1]),
            )
        )
    if since:
        stmt = stmt.where(alias.c.scraped_at >= since)
    stmt = stmt.order_by(alias.c.scraped_at.desc(), alias.c.id.desc()).limit(limit)
    rows = await d1_exec(stmt, timeout=90.0)
    if rows is None:
        raise RuntimeError("aspect_select_failed")
    return rows


MOVIE_POST_CHUNK = 40


async def _movie_pages(table: str, movie_id: str, reprocess_empty: bool | str):
    """--movie-id: đọc theo từng nhóm bài của phim qua index post_id (09/11/2026). Bản đầu lọc `post_id IN (bài của phim)` rồi
    sắp theo scraped_at - mỗi trang đọc và sắp lại cả trăm nghìn bình luận của phim, D1 báo quá tải từ trang thứ hai."""
    post_rows = await d1_exec(select(posts_table.c.id).where(posts_table.c.movie_id == movie_id), timeout=90.0)
    if post_rows is None:
        raise RuntimeError("aspect_select_failed")
    post_ids = [row["id"] for row in post_rows]
    for i in range(0, len(post_ids), MOVIE_POST_CHUNK):
        chunk = post_ids[i : i + MOVIE_POST_CHUNK]
        if table == "posts":
            p = posts_table.alias("p")
            stmt = select(
                p.c.id,
                p.c.scraped_at,
                func.substr(p.c.content, 1, POST_TEXT_LIMIT).label("message"),
            ).where(p.c.id.in_(chunk), text(pending_sql("p", reprocess_empty)), relevant_post(p))
        else:
            c = comments_table.alias("c")
            par = comments_table.alias("par")
            stmt = (
                select(
                    c.c.id,
                    c.c.scraped_at,
                    c.c.message,
                    par.c.message.label("parent_message"),
                )
                .select_from(
                    c.outerjoin(par, and_(par.c.platform == c.c.platform, par.c.external_id == c.c.parent_external_id))
                )
                .where(c.c.post_id.in_(chunk), text(pending_sql("c", reprocess_empty)))
            )
        rows = await d1_exec(stmt, timeout=90.0)
        if rows is None:
            raise RuntimeError("aspect_select_failed")
        if rows:
            yield rows


async def _save(table: str, aspects: dict[str, list[str]], reprocess_empty: bool | str = False) -> int:
    """Một câu UPDATE cho cả khối qua json_each, tra theo khoá chính. Dấu "+" chặn planner dùng index trên aspects (cùng
    bẫy với sentiment 19/10/2026: điều kiện IS NULL có index làm câu UPDATE quét mọi dòng chưa có nhãn)."""
    if not aspects:
        return 0
    payload = json.dumps([{"id": cid, "a": json.dumps(labels)} for cid, labels in aspects.items()])
    result = await d1_query(
        f"UPDATE {table} SET aspects = j.a, aspects_source = '{SOURCE}' "
        f"FROM (SELECT value ->> 'id' AS id, value ->> 'a' AS a FROM json_each(?1)) AS j "
        f"WHERE {table}.id = j.id AND {pending_sql(table, reprocess_empty)}",
        [payload],
        timeout=60.0,
    )
    if result is None:
        logger.warning("aspect_save_failed", table=table, count=len(aspects))
        return 0
    return len(aspects)


async def run(args: argparse.Namespace) -> None:
    """Gán khía cạnh (`aspects` dạng "key:+/-") cho bình luận bằng model ViSoBERT nhiều nhãn, ghi lại các comment
    mới/thiếu nhãn theo lô."""
    from datetime import UTC, datetime, timedelta

    if not args.model.exists():
        raise SystemExit(f"Chưa có model ở {args.model} - copy từ máy đã train (scripts/ml/aspect_finetune.py).")
    model = AspectModel(args.model, args.batch_size)
    logger.info("aspect_model", model=str(args.model), device=model.device, labels=len(model.labels))
    if not args.dry_run:
        await _ensure_columns(args.table)
        if args.table == "comments" and args.reprocess_empty is True and not args.dry_run:
            await d1_query(PENDING_INDEX_SQL, timeout=120.0, quiet=True)
    since = (datetime.now(tz=UTC) - timedelta(days=args.days)).isoformat() if args.days else None
    totals: Counter[str] = Counter()
    cursor: tuple[str, str] | None = None
    sem = asyncio.Semaphore(SAVE_CONCURRENCY)
    started = time.monotonic()

    async def save_chunk(chunk: dict[str, list[str]]) -> int:
        async with sem:
            return await _save(args.table, chunk, args.reprocess_empty)

    async def pages():
        nonlocal cursor
        if args.movie_id:
            async for rows in _movie_pages(args.table, args.movie_id, args.reprocess_empty):
                yield rows
            return
        while args.limit is None or totals["selected"] < args.limit:
            page = PAGE_SIZE if args.limit is None else min(PAGE_SIZE, args.limit - totals["selected"])
            rows = await _select(args.table, page, cursor, since, args.reprocess_empty)
            if not rows:
                return
            cursor = (str(rows[-1]["scraped_at"] or ""), str(rows[-1]["id"]))
            yield rows

    async for rows in pages():
        if args.limit is not None and totals["selected"] >= args.limit:
            break
        totals["selected"] += len(rows)
        result: dict[str, list[str]] = {}
        model_rows = []
        for row in rows:
            if args.table == "comments" and rule_sentiment(row.get("message")) is not None:
                result[row["id"]] = []  # không mang nội dung
                totals["no_content"] += 1
            else:
                model_rows.append(row)
        preds = await asyncio.to_thread(
            model.predict, [with_parent_context(row["message"], row.get("parent_message")) for row in model_rows]
        )
        for row, labels in zip(model_rows, preds, strict=True):
            if slang_positive(row.get("message")):
                # Tiếng lóng khen ("t gãy khúc này") model đọc thành chê.
                labels = [label[:-1] + "+" if label.endswith(":-") else label for label in labels]
            result[row["id"]] = labels
            totals["with_aspect" if labels else "no_aspect"] += 1
            for label in labels:
                totals[label] += 1
        if args.dry_run:
            for row in rows[:50]:
                print(f"{', '.join(result[row['id']]) or '-':28s} {' '.join(str(row['message']).split())[:100]}")
            break
        items = list(result.items())
        # Ghi xong trang này rồi mới chọn trang sau (trang sau chọn lại aspects IS NULL theo con trỏ).
        saved = await asyncio.gather(
            *(save_chunk(dict(items[i : i + SAVE_CHUNK])) for i in range(0, len(items), SAVE_CHUNK))
        )
        totals["saved"] += sum(saved)
        elapsed = max(time.monotonic() - started, 1)
        logger.info(
            "aspect_label_page",
            table=args.table,
            page=len(rows),
            saved=totals["saved"],
            with_aspect=totals["with_aspect"],
            per_minute=round(totals["saved"] / elapsed * 60),
        )
        if totals["saved"] == 0 and totals["selected"] >= PAGE_SIZE * 2:
            logger.error("aspect_label_nothing_saved", hint="D1 lỗi - dừng lượt này")
            break
    logger.info(
        "aspect_label_finished",
        table=args.table,
        dry_run=args.dry_run,
        minutes=round((time.monotonic() - started) / 60, 1),
        **{k: v for k, v in totals.items() if ":" not in k},
        top_aspects=dict(Counter({k: v for k, v in totals.items() if ":" in k}).most_common(6)),
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--table", choices=("comments", "posts"), default="comments")
    parser.add_argument("--model", type=Path, default=MODEL_DIR)
    parser.add_argument("--batch-size", type=int, default=64)
    parser.add_argument("--days", type=float, help="chỉ dòng thu thập trong N ngày gần nhất")
    parser.add_argument("--limit", type=int, help="tối đa ngần này dòng lượt này")
    parser.add_argument(
        "--reprocess-ai",
        "--reprocess-empty",
        dest="reprocess_empty",
        action="store_true",
        help="gán lại mọi dòng chưa qua model (nhãn AI cũ, [] cũ), nên kèm --days",
    )
    parser.add_argument(
        "--relabel-model",
        dest="reprocess_empty",
        action="store_const",
        const="model",
        help="như --reprocess-ai và gán lại cả dòng model đã gán (sau khi thay model), nên kèm --days hoặc --movie-id",
    )
    parser.add_argument("--movie-id", help="chỉ bình luận / bài của một phim")
    parser.add_argument("--dry-run", action="store_true", help="gán một trang và in ra, không ghi")
    asyncio.run(run(parser.parse_args()))

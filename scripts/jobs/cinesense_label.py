"""Gán nhãn bằng CineSense v2 (app/ml/cinesense.py) - một model đa nhiệm thay 3 job ViSoBERT: cảm xúc (visobert_label),
giai đoạn khán giả (stage_label) và "Tiêu cực về" (negative_comment_label). Chạy ở máy local / VPS, không tốn quota AI.

Mỗi dòng chạy model MỘT lần, ghi cả ba nhóm cột:
- sentiment: pos -> positive, neu -> neutral, neg -> negative, irr (không liên quan) -> neutral; sentiment_confidence = xác suất
  lớp thắng (irr dùng p_irr); sentiment_source = 'cinesense'.
- audience_stage (hong / da_xem / khac), kẹp 'da_xem' -> 'khac' khi đăng trước mốc có thể đã xem (clamp_stage); bình luận ghi thêm
  stage_source = 'model'. Dòng stage_source = 'rule' (chỉ tag / icon) giữ nguyên giai đoạn.
- negative_target (chỉ bình luận): chỉ khi sentiment = negative: phim -> film, nguoi -> crew, cai_nhau -> argument; rap / none ->
  NULL. Không tiêu cực thì NULL.
Bình luận chỉ có tag / icon / quá ngắn (rule_sentiment) không chạy model: ghi nhãn luật (sentiment_source = 'rule') như ingest.

Chọn dòng: scraped_at trong --days ngày gần nhất, mới nhất trước, theo con trỏ (scraped_at, id). Không --relabel: chỉ dòng
sentiment IS NULL. --relabel: dòng sentiment_source IN ('visobert', 'cinesense') hoặc NULL; KHÔNG ghi đè nhãn 'rule' hay nhãn
AI khác. Dấu "+" ở điều kiện nhãn chặn planner D1 chọn index theo cột nhãn (bẫy quét cả bảng), đường truy cập là scraped_at.

    python -m scripts.jobs.cinesense_label --dry-run --limit 50
    python -m scripts.jobs.cinesense_label --days 0.25 --batch-size 32          # timer 30 phút
    python -m scripts.jobs.cinesense_label --target comments --days 14 --relabel
"""

from __future__ import annotations

import argparse
import asyncio
import json
import time
from collections import Counter
from datetime import datetime
from typing import Any

from sqlalchemy import and_, func, or_, select, text

from app.ai.domain.aspects import clamp_stage, watched_from
from app.ai.tasks.comments.sentiment_rules import is_tag_or_icon, rule_sentiment
from app.clients.databases.d1 import d1_query
from app.core.logging import get_logger
from app.ml import cinesense
from app.repositories.d1.posts.post_filters import MIN_CONTENT_LENGTH, relevant_post
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import comments as comments_table
from app.repositories.d1.tables import movie_measure_settings, movies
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

logger = get_logger(__name__)

SOURCE = "cinesense"
RULE_SOURCE = "rule"
# Nguồn nhãn được phép gán đè khi --relabel (model ViSoBERT cũ, CineSense lượt trước, hoặc chưa ghi nguồn).
RELABEL_SOURCES = ("visobert", "cinesense")

SENTIMENT_TO_DB = {"pos": "positive", "neu": "neutral", "neg": "negative", "irr": "neutral"}
# Giá trị negative_target trong DB (negative_comment_label.TO_DB): film / crew / argument. rap, none -> NULL.
NEG_TARGET_TO_DB = {"phim": "film", "nguoi": "crew", "cai_nhau": "argument"}

PAGE_SIZE = 300
SAVE_CHUNK = 200  # dòng mỗi câu UPDATE (một tham số JSON nên không vướng giới hạn 100 tham số của D1)
SAVE_CONCURRENCY = 4
SAVE_SLEEP_SECONDS = 0.3  # nghỉ nhỏ giữa các lô ghi: tránh 429 / quá tải D1 như negative_comment_label
POST_TEXT_LIMIT = 600
# Bài viết: chỉ nhận "neg" khi model chắc từ ngưỡng này (30/12/2026: 200 bài model gắn tiêu cực được duyệt tay - CineSense đúng
# 27% ở mọi mức, 74% khi >= 0.9; ViSoBERT v4 cũ đúng 59%). Dưới ngưỡng lấy nhãn đứng thứ hai. Bình luận giữ như cũ.
POST_NEGATIVE_MIN_CONFIDENCE = 0.9
CONTEXT_LIMIT = 150


def best_label(probs: dict[str, float]) -> tuple[str, float]:
    """Nhãn có xác suất cao nhất (hoà thì lấy nhãn đứng trước) và xác suất đó."""
    best = ""
    best_prob = -1.0

    for label, prob in probs.items():
        if prob > best_prob:
            best = label
            best_prob = prob

    return best, best_prob


def post_sentiment(probs: dict[str, float]) -> tuple[str, float]:
    """Nhãn cảm xúc của bài viết: như best_label, nhưng "neg" dưới POST_NEGATIVE_MIN_CONFIDENCE thì lấy nhãn cao nhất còn lại."""
    label, prob = best_label(probs)

    if label != "neg" or prob >= POST_NEGATIVE_MIN_CONFIDENCE:
        return label, prob

    others = {}
    for other_label, other_prob in probs.items():
        if other_label != "neg":
            others[other_label] = other_prob

    return best_label(others)


def build_update(
    row: dict[str, Any],
    result: dict[str, dict[str, float]],
    starts: dict[str, datetime | None],
    *,
    is_comment: bool,
) -> dict[str, Any]:
    """Dòng cập nhật cho một bản ghi từ xác suất của model. Khoá: id, s (sentiment), c (confidence), src, st (stage), ss
    (stage_source, chỉ bình luận), nt (negative_target, chỉ bình luận). st = None: giữ giai đoạn hiện có (dòng luật)."""
    if is_comment:
        sent_label, sent_conf = best_label(result["sent"])
    else:
        sent_label, sent_conf = post_sentiment(result["sent"])
    sentiment = SENTIMENT_TO_DB[sent_label]
    stage, _ = best_label(result["stage"])
    movie_id = str(row.get("movie_id") or "")

    if movie_id in starts:
        stage = clamp_stage(stage, row.get("posted_at"), starts[movie_id])
    update: dict[str, Any] = {"id": row["id"], "s": sentiment, "c": round(sent_conf, 4), "src": SOURCE, "st": stage}

    if not is_comment:
        return update
    update["ss"] = "model"
    update["nt"] = None

    if sentiment == "negative":
        neg_label, _ = best_label(result["neg"])
        update["nt"] = NEG_TARGET_TO_DB.get(neg_label)

    if row.get("stage_source") == "rule":
        # Bình luận chỉ tag / icon: giai đoạn do luật (hong) - không ghi đè.
        update["st"] = None
        update["ss"] = "rule"

    return update


def build_rule_update(row: dict[str, Any], label: str) -> dict[str, Any]:
    """Dòng cập nhật cho bình luận không có nội dung (rule_sentiment): cảm xúc do luật, không chạy model. Giai đoạn chỉ ghi khi
    đang trống (hong cho tag / icon, khac cho còn lại - như ingest)."""
    stage = None

    if row.get("audience_stage") is None:
        stage = "khac"

        if is_tag_or_icon(row.get("message")):
            stage = "hong"

    return {"id": row["id"], "s": label, "c": 1.0, "src": RULE_SOURCE, "st": stage, "ss": "rule", "nt": None}


def label_guard_sql(name: str, relabel: bool) -> str:
    """Điều kiện theo nhãn (tên bảng/alias `name`), viết với dấu "+" để planner không dùng index của cột nhãn."""
    if relabel:
        sources = ", ".join(f"'{source}'" for source in RELABEL_SOURCES)

        return f"(+{name}.sentiment_source IN ({sources}) OR +{name}.sentiment_source IS NULL)"

    return f"+{name}.sentiment IS NULL"


def _label_guard(alias: Any, relabel: bool) -> Any:
    """Như label_guard_sql, dạng điều kiện SQLAlchemy cho câu chọn."""
    return text(label_guard_sql(alias.name, relabel))


def comments_select_stmt(limit: int, cursor: tuple[str, str] | None, since: str | None, *, relabel: bool) -> Any:
    """Câu chọn một trang bình luận cần gán nhãn, mới nhất trước. Kèm bài cha (nội dung 150 ký tự đầu làm ngữ cảnh, movie_id)
    và tên phim."""
    c, p, m = comments_table.alias("c"), posts_table.alias("p"), movies.alias("m")
    stmt = (
        select(
            c.c.id,
            c.c.scraped_at,
            c.c.posted_at,
            c.c.message,
            c.c.audience_stage,
            c.c.stage_source,
            p.c.movie_id,
            func.substr(p.c.content, 1, CONTEXT_LIMIT).label("context"),
            m.c.title.label("film"),
        )
        .select_from(c.outerjoin(p, p.c.id == c.c.post_id).outerjoin(m, m.c.id == p.c.movie_id))
        .where(_label_guard(c, relabel))
    )

    if since:
        stmt = stmt.where(c.c.scraped_at >= since)

    if cursor:
        stmt = stmt.where(or_(c.c.scraped_at < cursor[0], and_(c.c.scraped_at == cursor[0], c.c.id < cursor[1])))

    return stmt.order_by(c.c.scraped_at.desc(), c.c.id.desc()).limit(limit)


def posts_select_stmt(limit: int, cursor: tuple[str, str] | None, since: str | None, *, relabel: bool) -> Any:
    """Câu chọn một trang bài đăng liên quan tới phim cần gán nhãn (tiêu chí như visobert_label --table posts)."""
    p, m = posts_table.alias("p"), movies.alias("m")
    stmt = (
        select(
            p.c.id,
            p.c.scraped_at,
            p.c.posted_at,
            func.substr(p.c.content, 1, POST_TEXT_LIMIT).label("message"),
            p.c.movie_id,
            m.c.title.label("film"),
        )
        .select_from(p.outerjoin(m, m.c.id == p.c.movie_id))
        .where(_label_guard(p, relabel), relevant_post(p), func.length(func.trim(p.c.content)) >= MIN_CONTENT_LENGTH)
    )

    if since:
        stmt = stmt.where(p.c.scraped_at >= since)

    if cursor:
        stmt = stmt.where(or_(p.c.scraped_at < cursor[0], and_(p.c.scraped_at == cursor[0], p.c.id < cursor[1])))

    return stmt.order_by(p.c.scraped_at.desc(), p.c.id.desc()).limit(limit)


async def premiere_starts() -> dict[str, datetime | None]:
    """movie_id -> mốc có thể đã xem (UTC) của mọi phim; None khi phim không có ngày nào (da_xem -> khac)."""
    m, s = movies.alias("m"), movie_measure_settings.alias("s")
    rows = await d1_exec(
        select(m.c.id, func.nullif(s.c.premiere_date, "").label("premiere_date"), m.c.released_at).select_from(
            m.outerjoin(s, s.c.movie_id == m.c.id)
        ),
        quiet=True,
    )
    result: dict[str, datetime | None] = {}

    for row in rows or []:
        result[row["id"]] = watched_from(row.get("premiere_date"), row.get("released_at"))

    return result


async def save_chunk(table: str, updates: list[dict[str, Any]], *, relabel: bool) -> int:
    """Một câu UPDATE cho cả khối qua json_each. Chỉ ghi dòng còn đúng điều kiện chọn (AI / luật ghi trước trong lúc chạy
    thì giữ)."""
    if not updates:
        return 0
    guard = label_guard_sql(table, relabel)
    set_sql = (
        "sentiment = j.s, sentiment_confidence = j.c, sentiment_source = j.src, sentiment_classified_at = CURRENT_TIMESTAMP, "
        f"audience_stage = COALESCE(j.st, {table}.audience_stage)"
    )
    columns = {"id": "id", "s": "s", "c": "c", "src": "src", "st": "st"}

    if table == "comments":
        set_sql += ", stage_source = COALESCE(j.ss, comments.stage_source), negative_target = j.nt"
        columns["ss"] = "ss"
        columns["nt"] = "nt"
    result = await d1_query(json_update_sql(table, set_sql, columns, guard), [json.dumps(updates)], timeout=60.0)

    if result is None:
        logger.warning("cinesense_label_failed", step="save", table=table, count=len(updates))

        return 0

    return len(updates)


async def run_target(
    target: str, model: Any, starts: dict[str, datetime | None], args: argparse.Namespace
) -> Counter[str]:
    """Gán nhãn từng trang cho một bảng (comments / posts) tới khi hết dòng hoặc đủ --limit."""
    is_comment = target == "comments"
    since = since_iso(args.days)
    totals: Counter[str] = Counter()
    cursor: tuple[str, str] | None = None
    sem = asyncio.Semaphore(max(1, args.save_concurrency))
    started = time.monotonic()

    async def save(updates: list[dict[str, Any]]) -> int:
        async with sem:
            saved = await save_chunk(target, updates, relabel=args.relabel)
            await asyncio.sleep(SAVE_SLEEP_SECONDS)

            return saved

    while args.limit is None or totals["selected"] < args.limit:
        page = PAGE_SIZE

        if args.limit is not None:
            page = min(PAGE_SIZE, args.limit - totals["selected"])

        if is_comment:
            stmt = comments_select_stmt(page, cursor, since, relabel=args.relabel)
        else:
            stmt = posts_select_stmt(page, cursor, since, relabel=args.relabel)
        rows = await d1_exec(stmt, timeout=90.0)

        if rows is None:
            logger.error("cinesense_label_failed", step="select", table=target)
            raise SystemExit(1)

        if not rows:
            break
        cursor = (str(rows[-1]["scraped_at"] or ""), str(rows[-1]["id"]))
        totals["selected"] += len(rows)
        updates: list[dict[str, Any]] = []
        model_rows: list[dict[str, Any]] = []

        for row in rows:
            label = rule_sentiment(row.get("message")) if is_comment else None

            if label is not None:
                updates.append(build_rule_update(row, label))
                totals["rule"] += 1
            else:
                model_rows.append(row)
        inputs = []

        for row in model_rows:
            inputs.append(
                {
                    "type": "comment" if is_comment else "post",
                    "film": row.get("film") or "",
                    "text": row.get("message") or "",
                    "context": (row.get("context") or "") if is_comment else "",
                }
            )
        results = await asyncio.to_thread(model.predict_batch, inputs) if inputs else []

        preview: list[dict[str, Any]] = []

        for row, result in zip(model_rows, results, strict=True):
            update = build_update(row, result, starts, is_comment=is_comment)
            updates.append(update)
            totals[update["s"]] += 1

            if update.get("nt"):
                totals["negative_target"] += 1
            preview.append(
                {
                    "sentiment": update["s"],
                    "confidence": update["c"],
                    "stage": update["st"],
                    "negative_target": update.get("nt"),
                    "message": one_line(row.get("message") or "", 110),
                }
            )

        if args.dry_run:
            log_preview("cinesense_label", preview, limit=50)
            break
        chunks = [save(chunk) for chunk in chunked(updates, SAVE_CHUNK)]
        totals["saved"] += sum(await asyncio.gather(*chunks))
        elapsed = max(time.monotonic() - started, 1)
        logger.info(
            "cinesense_label_page",
            table=target,
            page=len(rows),
            totals=dict(totals),
            per_minute=round(totals["saved"] / elapsed * 60),
        )

    logger.info(
        "cinesense_label_finished",
        table=target,
        **totals,
        dry_run=args.dry_run,
        minutes=round((time.monotonic() - started) / 60, 1),
    )

    return totals


async def run(args: argparse.Namespace) -> None:
    """Nạp model một lần rồi gán nhãn lần lượt các bảng theo --target."""
    directory = cinesense.model_dir()

    if not (directory / "model.pt").exists():
        raise SystemExit(
            f"Chưa có model CineSense ở {directory} - chép thư mục export_cinesense vào đó (hoặc đặt CINESENSE_MODEL_DIR)."
        )
    model = cinesense.load(directory, args.batch_size)
    starts = await premiere_starts()
    targets = ["comments", "posts"] if args.target == "both" else [args.target]

    for target in targets:
        await run_target(target, model, starts, args)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Đọc tham số dòng lệnh."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--days", type=float, default=0.25, help="chỉ dòng thu thập trong N ngày gần nhất (mặc định 0.25)"
    )
    parser.add_argument("--limit", type=int, help="tối đa ngần này dòng mỗi bảng lượt này")
    parser.add_argument(
        "--relabel",
        action="store_true",
        help="gán đè dòng sentiment_source IN ('visobert', 'cinesense') hoặc NULL; không đụng nhãn 'rule' / AI khác",
    )
    parser.add_argument("--target", choices=("comments", "posts", "both"), default="both")
    add_batch_argument(parser, 32)
    add_dry_run_argument(parser, "gán một trang và log ra, không ghi")
    parser.add_argument("--save-concurrency", type=int, default=SAVE_CONCURRENCY)
    args = parser.parse_args(argv)

    if args.relabel and not args.days and not args.limit:
        parser.error("--relabel cần --days (hoặc --limit) để không quét cả bảng")

    return args


if __name__ == "__main__":
    asyncio.run(run(parse_args()))

"""Tính lại nhãn độ liên quan của bài thuộc MỘT phim bằng luật HIỆN TẠI của ingest (cùng hàm _final_relevance: mention_check,
before_campaign, strict / common_phrase / ambiguous_title...), rồi so với nhãn đang lưu. Dùng sau khi sửa luật khớp tên phim
(22/12/2026: ranh giới từ + "Đất Đỏ" là tên cụm từ thông dụng) để dọn bài đã gán sai.

Chỉ xét bài đang hiển thị (related, hoặc nhãn NULL + keyword_match > 0) và bài đang ẩn nhãn `uncertain`; bài `not_related` giữ
nguyên (quyết định của AI/luật khác), bài booking đang theo dõi (tracked_posts) luôn giữ. Chỉ đổi nhãn, KHÔNG xoá bài.

    python -m scripts.tools.recompute_movie_relevance --slug dat-do --samples 30            # chỉ in (mặc định)
    python -m scripts.tools.recompute_movie_relevance --slug dat-do --since 2026-10-01
    python -m scripts.tools.recompute_movie_relevance --slug dat-do --apply                 # ghi nhãn (có file sao lưu CSV)

--apply ghi file CSV sao lưu (cùng định dạng recheck_hashtag_only) vào ~/cinemark-ml/relevance_backups/ TRƯỚC mỗi lô UPDATE; khôi
phục bằng `python -m scripts.tools.recheck_hashtag_only --revert <file.csv> [--apply]`. Mỗi UPDATE chỉ ghi khi nhãn trong D1 vẫn
bằng nhãn lúc đọc (không đè nhãn người khác vừa đổi).
"""

from __future__ import annotations

import argparse
import asyncio
import random
from collections import Counter
from datetime import UTC, datetime

from sqlalchemy import or_, select

from app.core.config import settings
from app.core.logging import get_logger
from app.repositories.d1.posts.post_matching import contains_keyword
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import keywords as keywords_table
from app.repositories.d1.tables import posts as posts_table
from app.workers.ingest_consumer.main import _final_relevance
from scripts.tools.recheck_hashtag_only import (
    CHUNK,
    PAGE,
    append_backup,
    is_tracked,
    load_movies,
    load_tracked_tokens,
    new_backup_path,
)

logger = get_logger(__name__)

# Nhãn rỗng (NULL) trong D1 được gom thành khoá này để so sánh/ghi.
NULL_LABEL = ""


async def fetch_page(movie_id: str, last_id: str, since: str | None) -> list[dict]:
    """Một trang bài của phim (kèm từ khoá tìm ra bài), id > last_id: đang hiển thị hoặc đang ẩn `uncertain`."""
    p = posts_table.alias("p")
    k = keywords_table.alias("k")
    stmt = (
        select(
            p.c.id,
            p.c.platform,
            p.c.external_id,
            p.c.url,
            p.c.content,
            p.c.posted_at,
            p.c.relevance_label,
            p.c.relevance_confidence,
            p.c.relevance_labeled_at,
            p.c.keyword_match,
            k.c.keyword.label("keyword"),
        )
        .select_from(p.outerjoin(k, k.c.id == p.c.keyword_id))
        .where(
            p.c.movie_id == movie_id,
            p.c.id > last_id,
            or_(
                p.c.relevance_label.in_(["related", "uncertain"]),
                (p.c.relevance_label.is_(None)) & (p.c.keyword_match > 0),
            ),
        )
    )

    if since:
        stmt = stmt.where(p.c.posted_at >= since)
    stmt = stmt.order_by(p.c.id).limit(PAGE)

    return await d1_exec(stmt, timeout=120.0) or []


async def fetch_rows(movie_id: str, since: str | None) -> list[dict]:
    """Toàn bộ bài cần xét của phim, đọc theo từng trang nhỏ (id tăng dần)."""
    rows: list[dict] = []
    last_id = ""

    while True:
        page = await fetch_page(movie_id, last_id, since)

        if not page:
            break
        rows.extend(page)
        last_id = page[-1]["id"]

    return rows


def is_displayed(label: str | None, keyword_match: int | None) -> bool:
    """Bài đang hiện trên dashboard (cùng định nghĩa relevant_post): related, hoặc NULL + keyword_match > 0.

    Args:
        label: Nhãn độ liên quan.
        keyword_match: Cờ khớp từ khoá của bài.

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """

    if label == "related":
        return True

    return label is None and bool(keyword_match and keyword_match > 0)


def recompute(row: dict, movie: dict, other_titles: tuple[str, ...]) -> tuple[str | None, str | None]:
    """(nhãn mới, lý do) của một bài theo luật hiện tại; nhãn mới None khi luật không kết luận (giữ nguyên nhãn cũ).

    Args:
        row: Bài đọc từ D1 (kèm cột keyword).
        movie: Phim (load_movies, có keywords đang bật).
        other_titles: Tên các phim đang theo dõi khác.
    """

    platform = row["platform"]
    keyword = row.get("keyword")
    old_label = row.get("relevance_label")
    draft = {"content": row.get("content"), "posted_at": row.get("posted_at")}
    ai_relevant, new_label, context = _final_relevance(
        draft,
        movie,
        old_label,
        row.get("relevance_confidence"),
        platform=platform,
        strict=settings.is_strict_movie(movie.get("slug"), platform),
        has_keyword=contains_keyword(row.get("content"), keyword),
        keyword_text=keyword,
        other_titles=other_titles,
    )

    if ai_relevant is True:
        return "related", context or "related"

    if ai_relevant is False:
        return new_label or "uncertain", context

    return None, context


async def apply_changes(items: list[dict], backup) -> int:
    """Sao lưu nhãn cũ vào CSV rồi UPDATE có điều kiện (nhãn trong D1 vẫn bằng nhãn lúc đọc), mỗi lần CHUNK bài.

    Args:
        items: Các dòng {post_id, movie_id, old_label, old_labeled_at, new_label, reason}.
        backup: Đường dẫn file CSV sao lưu.
    """

    now = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S")
    groups: dict[tuple[str, str], list[dict]] = {}

    for item in items:
        groups.setdefault((item["old_label"], item["new_label"]), []).append(item)
    written = 0

    for (old_label, new_label), group in groups.items():
        for i in range(0, len(group), CHUNK):
            chunk = group[i : i + CHUNK]
            append_backup(backup, chunk)
            values: dict = {"relevance_label": new_label, "relevance_labeled_at": now}

            if new_label == "related":
                values.update(relevance_confidence=1.0, keyword_match=1)
            stmt = posts_table.update().where(posts_table.c.id.in_([item["post_id"] for item in chunk]))

            if old_label == NULL_LABEL:
                stmt = stmt.where(posts_table.c.relevance_label.is_(None))
            else:
                stmt = stmt.where(posts_table.c.relevance_label == old_label)
            result = await d1_exec(stmt.values(**values).returning(posts_table.c.id))
            written += len(result or [])

    return written


def sample_line(row: dict, reason: str | None) -> str:
    """Một dòng mẫu: nền tảng, lý do, 130 ký tự đầu của bài, url."""

    text = (row.get("content") or "").replace("\n", " ")[:130]

    return f"[{row['platform']}] ({reason}) {text} | {row.get('url') or ''}"


async def run(slug: str, since: str | None, apply: bool, samples: int) -> None:
    """Đọc bài của phim, tính lại nhãn, in số lượng + mẫu từng chiều đổi; --apply thì ghi (có sao lưu).

    Args:
        slug: Slug phim.
        since: Chỉ xét bài posted_at từ ngày này (ISO) hoặc None.
        apply: True thì ghi nhãn vào D1.
        samples: Số bài mẫu in cho mỗi chiều đổi.
    """

    all_movies = await load_movies(set())
    movie = next((m for m in all_movies.values() if m.get("slug") == slug), None)

    if movie is None:
        raise SystemExit(f"Không thấy phim slug={slug}")
    other_titles = tuple(m["title"] for mid, m in all_movies.items() if mid != movie["id"])
    tracked = await load_tracked_tokens(movie["id"])
    rows = await fetch_rows(movie["id"], since)
    counts: Counter[str] = Counter()
    hide_samples: list[str] = []
    show_samples: list[str] = []
    hide_reasons: Counter[str] = Counter()
    changes: list[dict] = []
    common_phrase = movie.get("slug") in settings.common_phrase_movies
    logger.info(
        "recompute_start", slug=slug, movie_id=movie["id"], rows=len(rows), common_phrase=common_phrase, apply=apply
    )

    for row in rows:
        counts["checked"] += 1

        if is_tracked(row, tracked):
            counts["tracked_kept"] += 1
            continue
        old_label = row.get("relevance_label")
        was_shown = is_displayed(old_label, row.get("keyword_match"))
        new_label, reason = recompute(row, movie, other_titles)

        if new_label is None:
            counts["no_verdict"] += 1
            continue
        will_show = new_label == "related"

        if was_shown and not will_show:
            counts["related_to_hidden"] += 1
            hide_reasons[reason or "-"] += 1
            hide_samples.append(sample_line(row, reason))
        elif not was_shown and will_show:
            counts["hidden_to_related"] += 1
            show_samples.append(sample_line(row, reason))
        else:
            counts["unchanged"] += 1

        # Chỉ ghi khi hiển thị đổi hoặc nhãn hiển thị đổi giữa hai nhãn ẩn (uncertain <-> not_related).
        if (new_label or NULL_LABEL) == (old_label or NULL_LABEL):
            continue

        if was_shown == will_show and not (old_label == "uncertain" and new_label == "not_related"):
            continue
        changes.append(
            {
                "post_id": row["id"],
                "movie_id": movie["id"],
                "old_label": old_label or NULL_LABEL,
                "old_labeled_at": row.get("relevance_labeled_at") or "",
                "new_label": new_label,
                "reason": reason or "",
            }
        )

    logger.info("recompute_totals", slug=slug, apply=apply, **counts)

    for reason, count in hide_reasons.most_common():
        logger.info("recompute_hide_reason", reason=reason, count=count)
    random.seed(7)

    for line in random.sample(hide_samples, min(samples, len(hide_samples))):
        logger.info("recompute_sample_hidden", sample=line)

    for line in random.sample(show_samples, min(samples, len(show_samples))):
        logger.info("recompute_sample_shown", sample=line)

    if not apply:
        logger.info("recompute_dry_run_done", changes=len(changes))
        return
    backup = new_backup_path("recompute_movie_relevance")
    written = await apply_changes(changes, backup)
    logger.info("recompute_applied", written=written, planned=len(changes), path=str(backup))


def main() -> None:
    """Đọc tham số dòng lệnh rồi chạy run()."""

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--slug", required=True, help="slug phim cần tính lại (vd. dat-do)")
    parser.add_argument("--since", default=None, help="chỉ xét bài có posted_at từ ngày này (ISO)")
    parser.add_argument("--apply", action="store_true", help="ghi nhãn vào D1 (mặc định chỉ in)")
    parser.add_argument("--samples", type=int, default=30, help="số bài mẫu in cho mỗi chiều đổi")
    args = parser.parse_args()
    asyncio.run(run(args.slug, args.since, args.apply, args.samples))


if __name__ == "__main__":
    main()

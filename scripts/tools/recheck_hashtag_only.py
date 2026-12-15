"""Xét lại các bài ĐANG HIỂN THỊ (related, hoặc nhãn NULL + keyword_match > 0) bằng hai luật mới của ingest:
hashtag_only (bài chỉ gắn phim bằng hashtag -> "uncertain") và before_campaign (đăng sớm hơn ngày chiếu hơn 365 ngày ->
"not_related"). Chỉ đổi nhãn, KHÔNG xoá bài; keyword_match giữ nguyên.

Ba lý do ẩn: before_campaign, no_mention (phim không được nhắc ở đâu, kể cả hashtag - dry-run in thêm
"other_film:<tên>" khi một phim khác đang theo dõi khớp rõ ràng; --apply chỉ ẩn, KHÔNG đổi movie_id) và hashtag_only.

Bỏ qua bài ingest luôn giữ: bài booking đang theo dõi (khớp tracked_posts theo mã bài/mã trong link). Bài từ trang nguồn đã
gắn phim (source_pages) KHÔNG nhận ra được từ dữ liệu đã lưu (posts không ghi nguồn) nên vẫn bị xét - xem mục báo cáo.

    python -m scripts.tools.recheck_hashtag_only --movie-id movie_xxx --samples 20            # chỉ in (mặc định)
    python -m scripts.tools.recheck_hashtag_only --movie-id movie_a,movie_b --since 2026-08-01
    python -m scripts.tools.recheck_hashtag_only --movie-id movie_xxx --apply                 # ghi nhãn (có file sao lưu CSV)
    python -m scripts.tools.recheck_hashtag_only --revert ~/cinemark-ml/relevance_backups/xxx.csv [--apply]

--apply luôn ghi file CSV sao lưu (nhãn cũ) vào ~/cinemark-ml/relevance_backups/ TRƯỚC mỗi lô UPDATE; --revert khôi phục
nhãn cũ từ file đó (mặc định chỉ in). Bài chỉ đổi nhãn, không bao giờ bị xoá.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import random
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

from sqlalchemy import select

from app.core.config import settings
from app.core.logging import get_logger
from app.repositories.d1.posts.post_filters import relevant_post
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import keywords as keywords_table
from app.repositories.d1.tables import movies as movies_table
from app.repositories.d1.tables import posts as posts_table
from app.repositories.d1.tables import tracked_posts as tracked_table
from app.services.crawl.posts.tracked_posts import _link_tokens
from app.services.relevance.relevance_rules import (
    STRONG_MENTION_KEEPS,
    before_campaign_reason,
    film_specific_hashtag,
    find_film,
    mention_check,
    plain_has_film_word,
    plain_text_without_hashtags,
)

logger = get_logger(__name__)

PAGE = 500  # bài mỗi trang đọc (nhỏ để D1 đỡ quá tải 7429)
CHUNK = 90  # id mỗi câu UPDATE (D1 tối đa 100 tham số)

BACKUP_DIR = Path("~/cinemark-ml/relevance_backups").expanduser()

BACKUP_FIELDS = ["post_id", "movie_id", "old_label", "old_labeled_at", "new_label", "reason"]

LABEL_BY_REASON = {
    "hashtag_only": "uncertain",
    "no_mention": "uncertain",
    "before_campaign": "not_related",
}


async def load_movies(only: set[str]) -> dict[str, dict]:
    """Phim (kèm từ khoá đang bật) cần xét; `only` rỗng = mọi phim."""
    stmt = select(
        movies_table.c.id,
        movies_table.c.title,
        movies_table.c.slug,
        movies_table.c.released_at,
        movies_table.c.director,
        movies_table.c.cast.label("cast"),
    )

    if only:
        stmt = stmt.where(movies_table.c.id.in_(sorted(only)))
    rows = await d1_exec(stmt, quiet=True) or []
    movies: dict[str, dict] = {}

    for row in rows:
        if row.get("title"):
            movies[row["id"]] = {**row, "keywords": []}
    keyword_rows = await d1_exec(
        select(keywords_table.c.movie_id, keywords_table.c.keyword).where(keywords_table.c.enabled == 1), quiet=True
    )

    for row in keyword_rows or []:
        if row["movie_id"] in movies and row.get("keyword"):
            movies[row["movie_id"]]["keywords"].append(row["keyword"])

    return movies


async def load_tracked_tokens(movie_id: str) -> set[str]:
    """Mã bài / mã trong link của các bài booking đang theo dõi của phim (cùng cách tracked_posts._tracked_tokens)."""
    rows = (
        await d1_exec(
            select(tracked_table.c.url, tracked_table.c.external_id).where(tracked_table.c.movie_id == movie_id),
            quiet=True,
        )
        or []
    )
    tokens: set[str] = set()

    for row in rows:
        tokens |= _link_tokens(f"{row.get('url') or ''} {row.get('external_id') or ''}")

    return tokens


def is_tracked(row: dict, tokens: set[str]) -> bool:
    """Bài là bài booking đang theo dõi (ingest luôn giữ, bỏ qua luật liên quan)."""

    if not tokens:
        return False
    text = " ".join(str(row.get(key) or "") for key in ("external_id", "url"))

    return bool(_link_tokens(text) & tokens)


async def fetch_page(movie_id: str, last_id: str, since: str | None) -> list[dict]:
    """Một trang bài đang hiển thị của phim, id > last_id, theo thứ tự id."""
    p = posts_table.alias("p")
    stmt = select(
        p.c.id,
        p.c.platform,
        p.c.external_id,
        p.c.url,
        p.c.author,
        p.c.content,
        p.c.posted_at,
        p.c.relevance_label,
        p.c.relevance_labeled_at,
    ).where(
        p.c.movie_id == movie_id,
        p.c.id > last_id,
        relevant_post(p),
    )

    if since:
        stmt = stmt.where(p.c.posted_at >= since)
    stmt = stmt.order_by(p.c.id).limit(PAGE)

    return await d1_exec(stmt, timeout=120.0) or []


def other_film_title(row: dict, movie: dict, all_movies: dict[str, dict]) -> str | None:
    """Tên phim khác đang theo dõi mà bài nói tới một cách rõ ràng (find_film strict, như bước chuyển phim của ingest), hoặc None."""
    found = find_film(
        row.get("content"),
        all_movies.values(),
        row.get("posted_at"),
        exclude_movie_id=movie["id"],
        strict=True,
        strict_slugs=settings.strict_relevance_movies,
        ambiguous_slugs=settings.ambiguous_title_movies,
    )

    if found is None:
        return None

    return found.get("title")


def decide(row: dict, movie: dict, author_affinity: bool = False) -> tuple[str | None, str | None]:
    """(lý do ẩn, lý do giữ) của bài theo các luật mới. Bài nhắc rõ phim (tên phim / hashtag riêng) thì giữ dù đăng sớm
    (casting, công bố dự án); còn lại bài đăng quá sớm là before_campaign, rồi mới tới mention_check."""
    weak_reason, kept_by = mention_check(
        row.get("content"), movie, movie["keywords"], row.get("posted_at"), author_affinity
    )

    if kept_by in STRONG_MENTION_KEEPS:
        return None, kept_by

    reason = before_campaign_reason(row.get("posted_at"), movie)

    if reason:
        return reason, None

    return weak_reason, kept_by


def author_key(row: dict) -> tuple[str, str] | None:
    """(nền tảng, tác giả) của bài; bài không có tác giả thì None (không tính tác giả hay nhắc phim)."""
    author = str(row.get("author") or "").strip().lower()

    if not author:
        return None

    return (row["platform"], author)


def authors_with_affinity(rows: list[dict], movie: dict) -> dict[tuple[str, str], int]:
    """Số bài có phần chữ nhắc phim (plain_mention) của từng tác giả trong các bài đang hiển thị của phim."""
    counts: dict[tuple[str, str], int] = {}

    for row in rows:
        key = author_key(row)

        if key is None:
            continue
        _, kept_by = mention_check(row.get("content"), movie, movie["keywords"], row.get("posted_at"))

        if kept_by == "plain_mention":
            counts[key] = counts.get(key, 0) + 1

    return counts


def new_backup_path() -> Path:
    """File CSV sao lưu nhãn cũ của một lần chạy (một file mỗi lần, đặt tên theo giờ)."""
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%d_%H%M%S")

    return BACKUP_DIR / f"recheck_hashtag_only_{stamp}.csv"


def append_backup(path: Path, rows: list[dict]) -> None:
    """Ghi thêm các dòng sao lưu (nhãn cũ + nhãn mới) vào CSV, có tiêu đề khi file mới tạo."""
    is_new = not path.exists()

    with path.open("a", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=BACKUP_FIELDS)

        if is_new:
            writer.writeheader()
        writer.writerows(rows)


async def apply_labels(hidden: dict[str, list[dict]], backup: Path) -> int:
    """Ghi nhãn theo từng lý do, mỗi lần CHUNK bài; sao lưu nhãn cũ vào CSV TRƯỚC mỗi lô UPDATE. `hidden`: lý do -> các
    dòng {post_id, movie_id, old_label, old_labeled_at}. Trả về số bài đã gửi lệnh ghi."""
    now = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S")
    written = 0

    for reason, items in hidden.items():
        label = LABEL_BY_REASON[reason]

        for i in range(0, len(items), CHUNK):
            chunk = items[i : i + CHUNK]
            backup_rows = []

            for item in chunk:
                backup_rows.append({**item, "new_label": label, "reason": reason})
            append_backup(backup, backup_rows)
            stmt = (
                posts_table.update()
                .where(posts_table.c.id.in_([item["post_id"] for item in chunk]))
                .values(relevance_label=label, relevance_labeled_at=now)
            )
            await d1_exec(stmt)
            written += len(chunk)

    return written


async def revert(csv_path: Path, apply: bool) -> None:
    """Khôi phục relevance_label + relevance_labeled_at từ CSV sao lưu, mỗi lần CHUNK bài. Mặc định chỉ đếm."""
    with csv_path.expanduser().open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    restored = 0
    logger.info("recheck_hashtag_revert_plan", rows=len(rows), apply=apply, path=str(csv_path))

    if not apply:
        return

    for i in range(0, len(rows), CHUNK):
        chunk = rows[i : i + CHUNK]
        # Gom theo cặp (nhãn cũ, ngày gán nhãn cũ) để mỗi câu UPDATE khôi phục một nhóm bài giống nhau.
        groups: dict[tuple[str, str], list[str]] = {}

        for row in chunk:
            key = (row["old_label"], row["old_labeled_at"])
            groups.setdefault(key, []).append(row["post_id"])

        for (old_label, old_labeled_at), ids in groups.items():
            stmt = (
                posts_table.update()
                .where(posts_table.c.id.in_(ids))
                .values(relevance_label=old_label or None, relevance_labeled_at=old_labeled_at or None)
            )
            await d1_exec(stmt)
            restored += len(ids)
    logger.info("recheck_hashtag_reverted", restored=restored)


def sample_row(movie: dict, row: dict, note: str = "") -> tuple[str, str, str, str]:
    """(tên phim, nền tảng, 120 ký tự đầu, url) của một bài mẫu."""

    return (
        movie["title"],
        row["platform"],
        (row["content"] or "").replace("\n", " ")[:120] + note,
        row.get("url") or "",
    )


async def fetch_movie_rows(movie_id: str, since: str | None) -> list[dict]:
    """Mọi bài đang hiển thị của phim, đọc theo từng trang nhỏ (id tăng dần). Giữ trong bộ nhớ để tính tác giả hay nhắc phim."""
    rows: list[dict] = []
    last_id = ""

    while True:
        page = await fetch_page(movie_id, last_id, since)

        if not page:
            break
        rows.extend(page)
        last_id = page[-1]["id"]

    return rows


async def run(movie_ids: set[str], since: str | None, apply: bool, samples: int, kept_samples: int) -> None:
    """Duyệt từng phim (hai lượt trên cùng các bài đã đọc: đếm bài nhắc phim theo tác giả, rồi phân loại), đếm và (khi
    --apply) sao lưu + ghi nhãn. In mẫu ngẫu nhiên mỗi lý do ẩn, mẫu bài giữ nhờ tên diễn viên / tác giả hay nhắc phim, cùng
    hai danh sách soi ẩn nhầm: bài bị ẩn nhưng có từ ngữ điện ảnh, và bài hashtag_only có hashtag đặc trưng của phim."""
    all_movies = await load_movies(set())
    movies = {mid: m for mid, m in all_movies.items() if not movie_ids or mid in movie_ids}
    totals: Counter[str] = Counter()
    picked: dict[str, list[tuple[str, str, str, str]]] = {"hashtag_only": [], "before_campaign": [], "no_mention": []}
    kept_picked: dict[str, list[tuple[str, str, str, str]]] = {"cast": [], "affinity": []}
    suspect_film_word: list[tuple[str, str, str, str]] = []
    suspect_film_hashtag: list[tuple[str, str, str, str]] = []
    backup = new_backup_path() if apply else None

    for movie_id, movie in movies.items():
        counts: Counter[str] = Counter()
        tokens = await load_tracked_tokens(movie_id)
        all_rows = await fetch_movie_rows(movie_id, since)
        mention_counts = authors_with_affinity(all_rows, movie)

        for start in range(0, len(all_rows), PAGE):
            hidden: dict[str, list[dict]] = {"hashtag_only": [], "before_campaign": [], "no_mention": []}

            for row in all_rows[start : start + PAGE]:
                if is_tracked(row, tokens):
                    counts["skipped_tracked"] += 1
                    continue
                counts["checked"] += 1
                key = author_key(row)
                own_mention = 0

                if key is not None:
                    _, own_kept = mention_check(row.get("content"), movie, movie["keywords"], row.get("posted_at"))
                    own_mention = 1 if own_kept == "plain_mention" else 0
                # Tác giả hay nhắc phim: từ 2 bài KHÁC của chính tác giả này có phần chữ nhắc phim.
                affinity = key is not None and mention_counts.get(key, 0) - own_mention >= 2
                reason, kept_by = decide(row, movie, affinity)

                if reason is None:
                    counts["kept"] += 1

                    if kept_by in ("film_hashtag", "cast", "affinity"):
                        counts["kept_by_" + kept_by] += 1

                    if kept_by in kept_picked:
                        kept_picked[kept_by].append(sample_row(movie, row))
                    continue
                counts[reason] += 1
                hidden[reason].append(
                    {
                        "post_id": row["id"],
                        "movie_id": movie_id,
                        "old_label": row.get("relevance_label") or "",
                        "old_labeled_at": row.get("relevance_labeled_at") or "",
                    }
                )
                note = ""

                if reason == "no_mention":
                    other = other_film_title(row, movie, all_movies)

                    if other:
                        counts["no_mention_other_film"] += 1
                        note = f" [other_film:{other}]"
                picked[reason].append(sample_row(movie, row, note))

                if plain_has_film_word(plain_text_without_hashtags(row.get("content"))):
                    suspect_film_word.append(sample_row(movie, row, f" [{reason}]"))

                if reason == "hashtag_only" and film_specific_hashtag(row.get("content"), movie):
                    suspect_film_hashtag.append(sample_row(movie, row))

            if apply and backup is not None:
                counts["written"] += await apply_labels(hidden, backup)

        totals.update(counts)
        logger.info("recheck_hashtag_movie", movie=movie["title"], movie_id=movie_id, apply=apply, **counts)
    logger.info(
        "recheck_hashtag_totals",
        apply=apply,
        movies=len(movies),
        suspect_film_word=len(suspect_film_word),
        suspect_film_hashtag=len(suspect_film_hashtag),
        **totals,
    )
    random.seed(7)
    groups = [
        *picked.items(),
        ("hidden_has_film_word", suspect_film_word),
        ("hashtag_only_film_hashtag", suspect_film_hashtag),
    ]

    for reason, items in groups:
        for title, platform, text, url in random.sample(items, min(samples, len(items))):
            logger.info("recheck_hashtag_sample", reason=reason, movie=title, platform=platform, text=text, url=url)

    for kept_by, items in kept_picked.items():
        for title, platform, text, url in random.sample(items, min(kept_samples, len(items))):
            logger.info(
                "recheck_hashtag_sample",
                reason="kept_by_" + kept_by,
                movie=title,
                platform=platform,
                text=text,
                url=url,
            )

    if backup is not None:
        logger.info("recheck_hashtag_backup", path=str(backup))


def parse_movie_ids(values: list[str]) -> set[str]:
    """--movie-id lặp lại hoặc cách nhau bằng dấu phẩy -> tập id."""
    ids: set[str] = set()

    for value in values:
        for part in value.split(","):
            if part.strip():
                ids.add(part.strip())

    return ids


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--movie-id",
        action="append",
        default=[],
        help="id phim (lặp lại hoặc cách nhau bằng dấu phẩy); bỏ trống = mọi phim",
    )
    parser.add_argument("--since", default=None, help="chỉ xét bài có posted_at từ ngày này (ISO)")
    parser.add_argument("--dry-run", action="store_true", default=True, help="chỉ in, không ghi (mặc định)")
    parser.add_argument("--revert", default=None, help="khôi phục nhãn từ file CSV sao lưu (cần --apply mới ghi)")
    parser.add_argument("--apply", action="store_true", help="ghi nhãn vào D1 (tắt dry-run)")
    parser.add_argument("--samples", type=int, default=30, help="in ngẫu nhiên N bài cho mỗi lý do ẩn")
    parser.add_argument(
        "--kept-samples", type=int, default=20, help="in N bài giữ nhờ diễn viên / tác giả hay nhắc phim"
    )
    parser.add_argument("--batch", type=int, default=500, help="số bài mỗi trang đọc")
    args = parser.parse_args()
    PAGE = max(50, args.batch)
    if args.revert:
        asyncio.run(revert(Path(args.revert), args.apply))
        raise SystemExit(0)
    asyncio.run(run(parse_movie_ids(args.movie_id), args.since, args.apply, args.samples, args.kept_samples))

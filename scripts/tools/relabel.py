"""Gán lại nhãn độ liên quan của bài ĐÃ vào D1 bằng luật HIỆN TẠI của ingest (app/services/relevance/decide.py:
final_relevance). Một CLI duy nhất thay cho recheck_hashtag_only / recompute_movie_relevance / relabel_hidden_posts.

Mặc định chỉ IN (dry-run); chỉ ghi khi có --apply. Mọi lần ghi đều lưu CSV sao lưu nhãn cũ vào ~/cinemark-ml/relevance_backups/
TRƯỚC mỗi lô UPDATE; mỗi UPDATE chỉ ghi khi nhãn trong D1 vẫn bằng nhãn lúc đọc (không đè nhãn người khác vừa đổi).
Chỉ đổi nhãn, KHÔNG xoá bài. Bài booking đang theo dõi (tracked_posts) luôn được giữ.

Các --mode:
  hashtag           Bài đang HIỂN THỊ: ẩn bài before_campaign (-> not_related) / hashtag_only, no_mention (-> uncertain).
                    --movie-id (nhiều lần hoặc cách nhau bằng phẩy; bỏ trống = mọi phim), --since (posted_at).
  recompute         Tính lại nhãn của MỘT/vài phim (--slug): ẩn bài sai và hiện lại bài đúng. Xét bài đang hiện + bài `uncertain`.
  wrongly-shown     Tìm bài đang hiện mà final_relevance nói phải ẩn (bài job relabel cũ có thể đã hiện nhầm): in số bài theo
                    phim + ghi CSV kế hoạch; --apply mới ẩn. --slug / --movie-id để thu hẹp, --labeled-since lọc theo
                    relevance_labeled_at.
  lift-hidden       Bài đang ẨN có tín hiệu phim rõ (final_relevance cho "related" với lý do trong --reasons) thì nâng lên
                    related. --since là scraped_at (mặc định 2026-09-01), --slug thu hẹp phim. Cần RELEVANCE_RULES_ONLY=false.
  promote-uncertain Bài `uncertain` mà final_relevance (qua promote_decision) cho "related" thì lên related. Ở chế độ
                    rules-only, bài qua cổng nhận theo manual_rules (không còn luật resolve_relevance chặt hơn); YouTube rác vẫn ẩn.
  restore           Trả nhãn cũ cho bài giờ được giữ theo luật hiện tại mà nhãn chưa bị đổi (--csv, lặp lại được).
  revert            Khôi phục nhãn cũ từ MỘT file CSV sao lưu (--csv).

    python -m scripts.tools.relabel --mode hashtag --movie-id movie_xxx --samples 20
    python -m scripts.tools.relabel --mode recompute --slug dat-do --samples 30
    python -m scripts.tools.relabel --mode wrongly-shown --labeled-since 2026-12-01            # dry-run
    python -m scripts.tools.relabel --mode wrongly-shown --labeled-since 2026-12-01 --apply
    python -m scripts.tools.relabel --mode lift-hidden --since 2026-09-01 --apply
    python -m scripts.tools.relabel --mode revert --csv ~/cinemark-ml/relevance_backups/xxx.csv [--apply]
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import random
from collections import Counter
from collections.abc import AsyncIterator, Callable, Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sqlalchemy import and_, not_, or_, select

from app.core.config import settings
from app.core.logging import get_logger
from app.repositories.d1.posts.post_filters import relevant_post
from app.repositories.d1.posts.post_matching import contains_keyword
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import keywords as keywords_table
from app.repositories.d1.tables import movies as movies_table
from app.repositories.d1.tables import posts as posts_table
from app.repositories.d1.tables import tracked_posts as tracked_table
from app.services.crawl.posts.tracked_posts import _link_tokens
from app.services.relevance.decide import final_relevance
from app.services.relevance.relevance_rules import (
    BEFORE_CAMPAIGN_REASON,
    HASHTAG_ONLY_REASON,
    NO_MENTION_REASON,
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

# Nhãn rỗng (NULL) trong D1 được gom thành khoá này để so sánh/ghi.
NULL_LABEL = ""

# Lý do ẩn của luật cổng (mention_check + before_campaign) -> nhãn ghi vào D1.
HIDE_REASONS = (BEFORE_CAMPAIGN_REASON, HASHTAG_ONLY_REASON, NO_MENTION_REASON)
LABEL_BY_REASON = {
    HASHTAG_ONLY_REASON: "uncertain",
    NO_MENTION_REASON: "uncertain",
    BEFORE_CAMPAIGN_REASON: "not_related",
}

# Nhãn ẩn và nhãn hiện: restore chỉ khôi phục từ nhãn ẩn về nhãn hiện, không bao giờ ngược lại.
HIDDEN_LABELS = ("uncertain", "not_related")
VISIBLE_OLD_LABELS = ("related", "")

# Lý do đủ chính xác để nâng hàng loạt (đo 17/10/2026 trên 225 bài ẩn): "cast" (tin đời tư diễn viên, diễn viên đóng
# nhiều phim) và "keyword_hashtag" (#teeyod2/#teeyod3 cho Tee Yod 4, hashtag quảng cáo thuốc cho Huyết Thống) sai nhiều.
DEFAULT_LIFT_REASONS = (
    "title_hashtag,phim_title,strong_near_title,quoted_title,full_title,release_window,distinct_keyword"
)

SampleRow = tuple[str, str, str, str]


# ---------------------------------------------------------------------------
# Dùng chung: đọc phim, bài, sao lưu CSV, ghi nhãn theo lô
# ---------------------------------------------------------------------------


async def load_movies(only_ids: set[str] | None = None, only_slugs: set[str] | None = None) -> dict[str, dict]:
    """Phim (kèm từ khoá đang bật) cần xét; hai tập lọc rỗng = mọi phim.

    Args:
        only_ids: Chỉ lấy các id phim này.
        only_slugs: Chỉ lấy các slug phim này.
    """

    stmt = select(
        movies_table.c.id,
        movies_table.c.title,
        movies_table.c.slug,
        movies_table.c.released_at,
        movies_table.c.director,
        movies_table.c.cast.label("cast"),
    )

    if only_ids:
        stmt = stmt.where(movies_table.c.id.in_(sorted(only_ids)))

    if only_slugs:
        stmt = stmt.where(movies_table.c.slug.in_(sorted(only_slugs)))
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


async def load_all_titles() -> dict[str, str]:
    """Tên của MỌI phim đang theo dõi (id -> tên): dùng làm other_titles khi xét từng phim."""

    all_movies = await load_movies()
    titles: dict[str, str] = {}

    for movie_id, movie in all_movies.items():
        titles[movie_id] = movie["title"]

    return titles


def other_titles_of(movie_id: str, titles: dict[str, str]) -> tuple[str, ...]:
    """Tên các phim đang theo dõi KHÁC phim này."""

    result: list[str] = []

    for other_id, title in titles.items():
        if other_id != movie_id:
            result.append(title)

    return tuple(result)


async def load_tracked_tokens(movie_id: str) -> set[str]:
    """Mã bài / mã trong link của các bài booking đang theo dõi của phim (cùng cách tracked_posts._tracked_tokens).

    Args:
        movie_id: Mã định danh phim.
    """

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
    """Bài là bài booking đang theo dõi (ingest luôn giữ, bỏ qua luật liên quan).

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """

    if not tokens:
        return False
    text = " ".join(str(row.get(key) or "") for key in ("external_id", "url"))

    return bool(_link_tokens(text) & tokens)


async def iter_post_pages(where: Callable[[Any], list], page_size: int | None = None) -> AsyncIterator[list[dict]]:
    """Đọc bài theo từng trang nhỏ (id tăng dần), kèm từ khoá tìm ra bài. `where(p)` trả các điều kiện trên bảng posts (alias p)."""

    size = page_size or PAGE
    p = posts_table.alias("p")
    k = keywords_table.alias("k")
    last_id = ""

    while True:
        stmt = (
            select(
                p.c.id,
                p.c.movie_id,
                p.c.platform,
                p.c.external_id,
                p.c.url,
                p.c.author,
                p.c.content,
                p.c.posted_at,
                p.c.relevance_label,
                p.c.relevance_confidence,
                p.c.relevance_labeled_at,
                p.c.keyword_match,
                k.c.keyword.label("keyword"),
            )
            .select_from(p.outerjoin(k, k.c.id == p.c.keyword_id))
            .where(p.c.id > last_id, *where(p))
            .order_by(p.c.id)
            .limit(size)
        )
        page = await d1_exec(stmt, timeout=120.0) or []

        if not page:
            break
        yield page
        last_id = page[-1]["id"]


async def fetch_movie_posts(
    movie_id: str, since: str | None, status: str, labeled_since: str | None = None
) -> list[dict]:
    """Toàn bộ bài cần xét của một phim. `status`: "visible" (đang hiện), "uncertain" (nhãn uncertain),
    "visible_or_uncertain" (đang hiện hoặc uncertain)."""

    def where(p: Any) -> list:
        conditions: list = [p.c.movie_id == movie_id]

        if status == "visible":
            conditions.append(relevant_post(p))
        elif status == "uncertain":
            conditions.append(p.c.relevance_label == "uncertain")
        else:
            conditions.append(
                or_(
                    p.c.relevance_label.in_(["related", "uncertain"]),
                    and_(p.c.relevance_label.is_(None), p.c.keyword_match > 0),
                )
            )

        if since:
            conditions.append(p.c.posted_at >= since)

        if labeled_since:
            conditions.append(p.c.relevance_labeled_at >= labeled_since)

        return conditions

    rows: list[dict] = []

    async for page in iter_post_pages(where):
        rows.extend(page)

    return rows


async def fetch_posts_by_id(ids: list[str]) -> dict[str, dict]:
    """Bài theo id (kể cả bài đang ẩn), mỗi lần CHUNK id."""

    posts: dict[str, dict] = {}
    p = posts_table

    for i in range(0, len(ids), CHUNK):
        chunk = ids[i : i + CHUNK]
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
            p.c.keyword_match,
        ).where(p.c.id.in_(chunk))

        for row in await d1_exec(stmt, timeout=120.0) or []:
            posts[row["id"]] = row

    return posts


def new_backup_path(prefix: str) -> Path:
    """File CSV sao lưu nhãn cũ của một lần chạy (một file mỗi lần, đặt tên theo giờ)."""

    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%d_%H%M%S")

    return BACKUP_DIR / f"{prefix}_{stamp}.csv"


def append_backup(path: Path, rows: list[dict]) -> None:
    """Ghi thêm các dòng sao lưu (nhãn cũ + nhãn mới) vào CSV, có tiêu đề khi file mới tạo."""

    is_new = not path.exists()

    with path.open("a", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=BACKUP_FIELDS)

        if is_new:
            writer.writeheader()
        writer.writerows(rows)


def make_change(row: dict, new_label: str, reason: str | None) -> dict:
    """Một dòng thay đổi/sao lưu: nhãn cũ của bài + nhãn mới + lý do."""

    return {
        "post_id": row["id"],
        "movie_id": row["movie_id"],
        "old_label": row.get("relevance_label") or NULL_LABEL,
        "old_labeled_at": row.get("relevance_labeled_at") or "",
        "new_label": new_label,
        "reason": reason or "",
    }


async def apply_changes(items: list[dict], backup: Path) -> int:
    """Sao lưu nhãn cũ vào CSV rồi UPDATE có điều kiện (nhãn trong D1 vẫn bằng nhãn lúc đọc), mỗi lần CHUNK bài.

    Args:
        items: Các dòng {post_id, movie_id, old_label, old_labeled_at, new_label, reason}.
        backup: Đường dẫn file CSV sao lưu.

    Returns:
        Số bài thực sự đổi nhãn (RETURNING).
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


async def write_old_labels(rows: list[dict], conditional: bool = False) -> int:
    """Ghi lại relevance_label + relevance_labeled_at theo các dòng {post_id, old_label, old_labeled_at}, mỗi lần CHUNK bài.
    `conditional=True` (restore): dòng phải có thêm `expected_label`, chỉ ghi khi nhãn hiện tại trong D1 vẫn bằng nó
    (không đè nhãn người khác vừa đổi) và đếm số dòng THỰC SỰ đổi (RETURNING). Ngược lại (revert) ghi vô điều kiện và trả về
    số bài đã gửi lệnh ghi."""

    restored = 0

    for i in range(0, len(rows), CHUNK):
        chunk = rows[i : i + CHUNK]
        # Gom theo (nhãn cũ, ngày gán nhãn cũ, nhãn hiện tại mong đợi) để mỗi câu UPDATE khôi phục một nhóm bài giống nhau.
        groups: dict[tuple[str, str, str], list[str]] = {}

        for row in chunk:
            key = (row["old_label"], row["old_labeled_at"], row.get("expected_label", "") if conditional else "")
            groups.setdefault(key, []).append(row["post_id"])

        for (old_label, old_labeled_at, expected), ids in groups.items():
            stmt = (
                posts_table.update()
                .where(posts_table.c.id.in_(ids))
                .values(relevance_label=old_label or None, relevance_labeled_at=old_labeled_at or None)
            )

            if conditional:
                stmt = stmt.where(posts_table.c.relevance_label == expected).returning(posts_table.c.id)
                result = await d1_exec(stmt)
                restored += len(result or [])
            else:
                await d1_exec(stmt)
                restored += len(ids)

    return restored


def sample_row(movie: dict, row: dict, note: str = "") -> SampleRow:
    """(tên phim, nền tảng, 120 ký tự đầu, url) của một bài mẫu."""

    return (
        movie["title"],
        row["platform"],
        (row["content"] or "").replace("\n", " ")[:120] + note,
        row.get("url") or "",
    )


def log_samples(event_reason: str, items: list[SampleRow], count: int) -> None:
    """In ngẫu nhiên tối đa `count` bài mẫu của một nhóm."""

    for title, platform, text, url in random.sample(items, min(count, len(items))):
        logger.info("relabel_cli_sample", group=event_reason, movie=title, platform=platform, text=text, url=url)


def parse_csv_list(values: list[str]) -> set[str]:
    """Tham số lặp lại hoặc cách nhau bằng dấu phẩy -> tập giá trị."""

    result: set[str] = set()

    for value in values:
        for part in value.split(","):
            if part.strip():
                result.add(part.strip())

    return result


# ---------------------------------------------------------------------------
# Quyết định nhãn (mọi mode đều đi qua final_relevance)
# ---------------------------------------------------------------------------


def draft_of(row: dict) -> dict:
    """Bản nháp bài (content + posted_at) đưa cho final_relevance."""

    return {"content": row.get("content"), "posted_at": row.get("posted_at")}


def decide(
    row: dict, movie: dict, author_affinity: bool = False, other_titles: Iterable[str | None] = ()
) -> tuple[str | None, str | None]:
    """(lý do ẩn, lý do giữ) của bài theo luật cổng của final_relevance (before_campaign, hashtag_only, no_mention). Bài nhắc
    rõ phim (tên phim / hashtag riêng) thì giữ dù đăng sớm. Lý do giữ (film_hashtag, cast, affinity...) chỉ để thống kê."""

    platform = row.get("platform") or ""
    _, _, context = final_relevance(
        draft_of(row),
        movie,
        None,
        None,
        platform=platform,
        strict=settings.is_strict_movie(movie.get("slug"), platform),
        has_keyword=True,
        other_titles=other_titles,
        author_affinity=author_affinity,
    )

    if context in HIDE_REASONS:
        return context, None
    _, kept_by = mention_check(
        row.get("content"), movie, movie.get("keywords", []), row.get("posted_at"), author_affinity, other_titles
    )

    return None, kept_by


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
    ai_relevant, new_label, context = final_relevance(
        draft_of(row),
        movie,
        row.get("relevance_label"),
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


def promote_decision(
    row: dict,
    movie: dict,
    other_titles: Iterable[str | None] = (),
) -> tuple[bool, str | None]:
    """Kiểm tra một bài đang mang nhãn `uncertain` có đủ tín hiệu rõ để nâng lên `related` hay không. Chỉ là lớp bọc mỏng
    quanh final_relevance (cùng luật với ingest/job relabel: mention_check, before_campaign, youtube_noise, strict,
    ambiguous_title, common_phrase), coi như đã khớp từ khoá. Trả về (nâng_lên, lý_do)."""

    platform = row.get("platform")
    ai_relevant, new_label, context = final_relevance(
        draft_of(row),
        movie,
        "uncertain",
        None,
        platform=platform,
        strict=settings.is_strict_movie(movie.get("slug"), platform),
        has_keyword=True,
        keyword_text=None,
        other_titles=other_titles,
    )

    if ai_relevant is not True or new_label != "related":
        return False, None

    return True, context or "promoted"


def author_key(row: dict) -> tuple[str, str] | None:
    """(nền tảng, tác giả) của bài; bài không có tác giả thì None (không tính tác giả hay nhắc phim)."""

    author = str(row.get("author") or "").strip().lower()

    if not author:
        return None

    return (row["platform"], author)


def authors_with_affinity(
    rows: list[dict], movie: dict, other_titles: Iterable[str | None] = ()
) -> dict[tuple[str, str], int]:
    """Số bài có phần chữ nhắc phim (plain_mention) của từng tác giả trong các bài đang hiển thị của phim."""

    counts: dict[tuple[str, str], int] = {}

    for row in rows:
        key = author_key(row)

        if key is None:
            continue
        _, kept_by = mention_check(
            row.get("content"), movie, movie["keywords"], row.get("posted_at"), other_titles=other_titles
        )

        if kept_by == "plain_mention":
            counts[key] = counts.get(key, 0) + 1

    return counts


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


# ---------------------------------------------------------------------------
# mode hashtag
# ---------------------------------------------------------------------------


async def run_hashtag(movie_ids: set[str], since: str | None, apply: bool, samples: int, kept_samples: int) -> None:
    """Duyệt từng phim (hai lượt trên cùng các bài đã đọc: đếm bài nhắc phim theo tác giả, rồi phân loại), đếm và (khi
    --apply) sao lưu + ghi nhãn. In mẫu ngẫu nhiên mỗi lý do ẩn, mẫu bài giữ nhờ tên diễn viên / tác giả hay nhắc phim, cùng
    hai danh sách soi ẩn nhầm: bài bị ẩn nhưng có từ ngữ điện ảnh, và bài hashtag_only có hashtag đặc trưng của phim."""

    all_movies = await load_movies()
    movies = {mid: m for mid, m in all_movies.items() if not movie_ids or mid in movie_ids}
    titles = await load_all_titles()
    totals: Counter[str] = Counter()
    picked: dict[str, list[SampleRow]] = {HASHTAG_ONLY_REASON: [], BEFORE_CAMPAIGN_REASON: [], NO_MENTION_REASON: []}
    kept_picked: dict[str, list[SampleRow]] = {"cast": [], "affinity": []}
    suspect_film_word: list[SampleRow] = []
    suspect_film_hashtag: list[SampleRow] = []
    backup = new_backup_path("relabel_hashtag") if apply else None

    for movie_id, movie in movies.items():
        counts: Counter[str] = Counter()
        tokens = await load_tracked_tokens(movie_id)
        all_rows = await fetch_movie_posts(movie_id, since, "visible")
        other_titles = other_titles_of(movie_id, titles)
        mention_counts = authors_with_affinity(all_rows, movie, other_titles)
        changes: list[dict] = []

        for row in all_rows:
            if is_tracked(row, tokens):
                counts["skipped_tracked"] += 1
                continue
            counts["checked"] += 1
            key = author_key(row)
            own_mention = 0

            if key is not None:
                _, own_kept = mention_check(
                    row.get("content"), movie, movie["keywords"], row.get("posted_at"), other_titles=other_titles
                )

                if own_kept == "plain_mention":
                    own_mention = 1
            # Tác giả hay nhắc phim: từ 2 bài KHÁC của chính tác giả này có phần chữ nhắc phim.
            affinity = key is not None and mention_counts.get(key, 0) - own_mention >= 2
            reason, kept_by = decide(row, movie, affinity, other_titles)

            if reason is None:
                counts["kept"] += 1

                if kept_by in ("film_hashtag", "cast", "affinity"):
                    counts["kept_by_" + kept_by] += 1

                if kept_by in kept_picked:
                    kept_picked[kept_by].append(sample_row(movie, row))
                continue
            counts[reason] += 1
            changes.append(make_change(row, LABEL_BY_REASON[reason], reason))
            note = ""

            if reason == NO_MENTION_REASON:
                other = other_film_title(row, movie, all_movies)

                if other:
                    counts["no_mention_other_film"] += 1
                    note = f" [other_film:{other}]"
            picked[reason].append(sample_row(movie, row, note))

            if plain_has_film_word(plain_text_without_hashtags(row.get("content"))):
                suspect_film_word.append(sample_row(movie, row, f" [{reason}]"))

            if reason == HASHTAG_ONLY_REASON and film_specific_hashtag(row.get("content"), movie, other_titles):
                suspect_film_hashtag.append(sample_row(movie, row))

        if apply and backup is not None and changes:
            counts["written"] += await apply_changes(changes, backup)

        totals.update(counts)
        logger.info("relabel_cli_movie", mode="hashtag", movie=movie["title"], movie_id=movie_id, apply=apply, **counts)
    logger.info(
        "relabel_cli_totals",
        mode="hashtag",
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
        log_samples(reason, items, samples)

    for kept_by, items in kept_picked.items():
        log_samples("kept_by_" + kept_by, items, kept_samples)

    if backup is not None:
        logger.info("relabel_cli_backup", path=str(backup))


# ---------------------------------------------------------------------------
# mode recompute / wrongly-shown
# ---------------------------------------------------------------------------


def plan_movie(rows: list[dict], movie: dict, other_titles: tuple[str, ...], tokens: set[str]) -> dict:
    """Tính lại nhãn các bài của một phim, KHÔNG chạm D1. Trả về counts, hide_reasons, hide_samples, show_samples, changes
    (chỉ gồm thay đổi đáng ghi: hiển thị đổi, hoặc uncertain -> not_related)."""

    counts: Counter[str] = Counter()
    hide_reasons: Counter[str] = Counter()
    hide_samples: list[str] = []
    show_samples: list[str] = []
    changes: list[dict] = []

    for row in rows:
        counts["checked"] += 1

        if is_tracked(row, tokens):
            counts["tracked_kept"] += 1
            continue
        old_label = row.get("relevance_label")
        was_shown = is_displayed(old_label, row.get("keyword_match"))
        new_label, reason = recompute(row, movie, other_titles)

        if new_label is None:
            counts["no_verdict"] += 1
            continue
        will_show = new_label == "related"
        text = (row.get("content") or "").replace("\n", " ")[:130]
        line = f"[{row['platform']}] ({reason}) {text} | {row.get('url') or ''}"

        if was_shown and not will_show:
            counts["related_to_hidden"] += 1
            hide_reasons[reason or "-"] += 1
            hide_samples.append(line)
        elif not was_shown and will_show:
            counts["hidden_to_related"] += 1
            show_samples.append(line)
        else:
            counts["unchanged"] += 1

        # Chỉ ghi khi hiển thị đổi hoặc nhãn ẩn đổi giữa hai nhãn ẩn (uncertain -> not_related).
        if (new_label or NULL_LABEL) == (old_label or NULL_LABEL):
            continue

        if was_shown == will_show and not (old_label == "uncertain" and new_label == "not_related"):
            continue
        changes.append(make_change(row, new_label, reason))

    return {
        "counts": counts,
        "hide_reasons": hide_reasons,
        "hide_samples": hide_samples,
        "show_samples": show_samples,
        "changes": changes,
    }


async def run_recompute(slugs: set[str], since: str | None, apply: bool, samples: int) -> None:
    """Đọc bài của phim, tính lại nhãn, in số lượng + mẫu từng chiều đổi; --apply thì ghi (có sao lưu)."""

    movies = await load_movies(only_slugs=slugs)

    if not movies:
        raise SystemExit(f"Không thấy phim slug={sorted(slugs)}")
    titles = await load_all_titles()
    backup = new_backup_path("relabel_recompute") if apply else None
    random.seed(7)

    for movie_id, movie in movies.items():
        rows = await fetch_movie_posts(movie_id, since, "visible_or_uncertain")
        tokens = await load_tracked_tokens(movie_id)
        logger.info(
            "relabel_cli_start",
            mode="recompute",
            slug=movie.get("slug"),
            movie_id=movie_id,
            rows=len(rows),
            common_phrase=movie.get("slug") in settings.common_phrase_movies,
            apply=apply,
        )
        plan = plan_movie(rows, movie, other_titles_of(movie_id, titles), tokens)
        logger.info(
            "relabel_cli_movie",
            mode="recompute",
            movie=movie["title"],
            movie_id=movie_id,
            apply=apply,
            **plan["counts"],
        )

        for reason, count in plan["hide_reasons"].most_common():
            logger.info("relabel_cli_hide_reason", reason=reason, count=count)

        for line in random.sample(plan["hide_samples"], min(samples, len(plan["hide_samples"]))):
            logger.info("relabel_cli_sample_change", direction="hidden", sample=line)

        for line in random.sample(plan["show_samples"], min(samples, len(plan["show_samples"]))):
            logger.info("relabel_cli_sample_change", direction="shown", sample=line)

        if not apply or backup is None:
            logger.info("relabel_cli_dry_run_done", changes=len(plan["changes"]))
            continue
        written = await apply_changes(plan["changes"], backup)
        logger.info("relabel_cli_applied", written=written, planned=len(plan["changes"]), path=str(backup))


async def run_wrongly_shown(
    movie_ids: set[str], slugs: set[str], since: str | None, labeled_since: str | None, apply: bool
) -> None:
    """Tìm bài đang hiện (related / NULL + keyword_match) mà final_relevance nói phải ẩn - những bài job relabel cũ (chỉ gọi
    resolve_relevance, bỏ qua mention_check / before_campaign / common_phrase) có thể đã hiện nhầm. In số bài theo phim, ghi CSV
    kế hoạch (cùng định dạng sao lưu); chỉ --apply mới ẩn bài (kèm CSV sao lưu riêng, khôi phục bằng --mode revert)."""

    movies = await load_movies(movie_ids, slugs)
    titles = await load_all_titles()
    plan_path = new_backup_path("relabel_wrongly_shown_plan")
    all_changes: list[dict] = []
    totals: Counter[str] = Counter()

    for movie_id, movie in movies.items():
        rows = await fetch_movie_posts(movie_id, since, "visible", labeled_since)

        if not rows:
            continue
        tokens = await load_tracked_tokens(movie_id)
        plan = plan_movie(rows, movie, other_titles_of(movie_id, titles), tokens)
        hide_changes: list[dict] = []

        for change in plan["changes"]:
            if change["new_label"] != "related":
                hide_changes.append(change)
        all_changes.extend(hide_changes)
        totals["checked"] += plan["counts"]["checked"]
        totals["wrongly_shown"] += len(hide_changes)
        logger.info(
            "relabel_cli_wrongly_shown",
            movie=movie["title"],
            movie_id=movie_id,
            checked=plan["counts"]["checked"],
            wrongly_shown=len(hide_changes),
        )

    for start in range(0, len(all_changes), CHUNK):
        append_backup(plan_path, all_changes[start : start + CHUNK])
    logger.info("relabel_cli_totals", mode="wrongly-shown", apply=apply, movies=len(movies), **totals)
    logger.info("relabel_cli_backup", path=str(plan_path), rows=len(all_changes))

    if not apply:
        logger.info("relabel_cli_dry_run_done", changes=len(all_changes))
        return
    backup = new_backup_path("relabel_wrongly_shown")
    written = await apply_changes(all_changes, backup)
    logger.info("relabel_cli_applied", written=written, planned=len(all_changes), path=str(backup))


# ---------------------------------------------------------------------------
# mode lift-hidden
# ---------------------------------------------------------------------------


async def run_lift_hidden(since: str, apply: bool, samples: int, allowed: set[str], slugs: set[str]) -> None:
    """Xét lại mọi bài đang ẩn bằng luật liên quan hiện hành (final_relevance) và nâng bài có tín hiệu phim lên "liên quan",
    để đổi luật cũng áp cho bài cũ. Chạy lại an toàn."""

    if settings.relevance_rules_only:
        raise SystemExit("lift-hidden cần RELEVANCE_RULES_ONLY=false (chế độ chỉ luật coi mọi bài qua cổng là related)")
    movies = await load_movies(only_slugs=slugs)
    titles = await load_all_titles()
    totals: Counter[str] = Counter()
    reasons: Counter[str] = Counter()
    per_movie: Counter[str] = Counter()
    picked: list[tuple[str, str, str]] = []
    backup = new_backup_path("relabel_lift_hidden") if apply else None

    def where(p: Any) -> list:
        # NOT COALESCE(RELEVANT_POST_SQL, 0): bài chưa được coi là liên quan.
        return [p.c.scraped_at >= since, not_(relevant_post(p))]

    async for page in iter_post_pages(where, 2000):
        changes: list[dict] = []

        for row in page:
            movie = movies.get(row["movie_id"])

            if movie is None:
                continue
            platform = row["platform"]
            relevant, _, context = final_relevance(
                draft_of(row),
                movie,
                "uncertain",
                None,
                platform=platform,
                strict=settings.is_strict_movie(movie.get("slug"), platform),
                has_keyword=False,
                keyword_text=row.get("keyword"),
                other_titles=other_titles_of(movie["id"], titles),
            )

            if relevant is not True or not context or context not in allowed:
                continue
            changes.append(make_change(row, "related", context))
            reasons[context] += 1
            per_movie[movie["title"]] += 1
            totals[platform] += 1
            picked.append((context, movie["title"], (row["content"] or "").replace("\n", " ")[:130]))
        totals["checked"] += len(page)
        totals["lifted"] += len(changes)

        if apply and backup is not None and changes:
            totals["written"] += await apply_changes(changes, backup)
        logger.info("relabel_cli_page", mode="lift-hidden", **totals)
    logger.info("relabel_cli_totals", mode="lift-hidden", apply=apply, since=since, **totals)
    logger.info("relabel_cli_lift_reasons", reasons=dict(reasons.most_common()))
    logger.info("relabel_cli_lift_by_movie", movies=dict(per_movie.most_common(12)))
    random.seed(7)

    for reason, title, text in random.sample(picked, min(samples, len(picked))):
        logger.info("relabel_cli_sample_change", direction="lifted", sample=f"{reason} | {title[:24]} | {text}")

    if backup is not None:
        logger.info("relabel_cli_backup", path=str(backup))


# ---------------------------------------------------------------------------
# mode promote-uncertain
# ---------------------------------------------------------------------------


async def run_promote_uncertain(movie_ids: set[str], since: str | None, apply: bool, samples: int) -> None:
    """Rà lại các bài đang bị ẩn với nhãn `uncertain` và nâng lên `related` nếu đạt luật liên quan hiện tại.
    Bắt buộc RELEVANCE_RULES_ONLY=false: chế độ chỉ luật coi mọi bài qua cổng tên phim là related, sẽ nâng cả bài nhiễu."""

    if settings.relevance_rules_only:
        raise SystemExit(
            "promote-uncertain cần RELEVANCE_RULES_ONLY=false (chế độ chỉ luật coi mọi bài qua cổng là related)"
        )
    movies = await load_movies(movie_ids)
    titles = await load_all_titles()
    totals: Counter[str] = Counter()
    picked_by_reason: dict[str, list[SampleRow]] = {}
    backup = new_backup_path("relabel_promote_uncertain") if apply else None

    for movie_id, movie in movies.items():
        counts: Counter[str] = Counter()
        rows = await fetch_movie_posts(movie_id, since, "uncertain")
        other_titles = other_titles_of(movie_id, titles)
        to_promote: list[dict] = []

        for row in rows:
            counts["checked"] += 1
            should_promote, reason = promote_decision(row, movie, other_titles)

            if not should_promote or reason is None:
                counts["kept_uncertain"] += 1
                continue
            counts["promoted"] += 1
            counts[f"reason:{reason}"] += 1
            to_promote.append(make_change(row, "related", reason))
            picked_by_reason.setdefault(reason, []).append(sample_row(movie, row, f" [{reason}]"))

        if apply and backup is not None and to_promote:
            counts["written"] += await apply_changes(to_promote, backup)
        totals.update(counts)

        if counts["checked"] > 0:
            logger.info(
                "relabel_cli_movie",
                mode="promote-uncertain",
                movie=movie["title"],
                movie_id=movie_id,
                apply=apply,
                **counts,
            )
    logger.info("relabel_cli_totals", mode="promote-uncertain", apply=apply, movies=len(movies), **totals)
    random.seed(7)

    for reason, items in sorted(picked_by_reason.items()):
        log_samples(reason, items, samples)

    if backup is not None:
        logger.info("relabel_cli_backup", path=str(backup))


# ---------------------------------------------------------------------------
# mode revert / restore
# ---------------------------------------------------------------------------


def read_backup_rows(paths: list[Path]) -> list[dict]:
    """Đọc mọi dòng của các CSV sao lưu, theo thứ tự file."""

    rows: list[dict] = []

    for path in paths:
        with path.expanduser().open(newline="", encoding="utf-8") as handle:
            rows.extend(csv.DictReader(handle))

    return rows


async def run_revert(csv_path: Path, apply: bool) -> None:
    """Khôi phục relevance_label + relevance_labeled_at từ CSV sao lưu, mỗi lần CHUNK bài. Mặc định chỉ đếm."""

    rows = read_backup_rows([csv_path])
    logger.info("relabel_cli_revert_plan", rows=len(rows), apply=apply, path=str(csv_path))

    if not apply:
        return
    restored = await write_old_labels(rows)
    logger.info("relabel_cli_reverted", restored=restored)


def build_restore_plan(rows: list[dict]) -> list[dict]:
    """Gộp các dòng sao lưu (từ một hay nhiều CSV, theo thứ tự đọc) thành MỘT dòng cho mỗi bài. Nhiều dòng của cùng bài được
    nối thành chuỗi khi dòng sau có old_label = new_label của dòng trước (hoặc ngược lại); chuỗi cho nhãn cũ NHẤT
    (old_label / old_labeled_at của dòng đầu) và nhãn hiện tại mong đợi (new_label của dòng cuối). Dòng không nối được vào chuỗi
    bị bỏ. Dòng kết quả có thêm `expected_label` (= new_label của dòng cuối).

    Args:
        rows: Danh sách bản ghi nguồn.
    """

    by_post: dict[str, list[dict]] = {}

    for row in rows:
        by_post.setdefault(row["post_id"], []).append(row)
    plan: list[dict] = []

    for post_rows in by_post.values():
        chain = [post_rows[0]]
        used = {0}
        changed = True

        while changed:
            changed = False

            for index, row in enumerate(post_rows):
                if index in used:
                    continue

                if row["old_label"] == chain[-1]["new_label"]:
                    chain.append(row)
                    used.add(index)
                    changed = True
                elif row["new_label"] == chain[0]["old_label"]:
                    chain.insert(0, row)
                    used.add(index)
                    changed = True
        first, last = chain[0], chain[-1]
        plan.append(
            {
                "post_id": first["post_id"],
                "movie_id": first["movie_id"],
                "old_label": first["old_label"],
                "old_labeled_at": first["old_labeled_at"],
                "new_label": last["new_label"],
                "expected_label": last["new_label"],
            }
        )

    return plan


def restore_decision(
    backup_row: dict,
    current: dict | None,
    movie: dict | None,
    other_titles: Iterable[str | None] = (),
    tracked_tokens: set[str] | None = None,
) -> tuple[bool, str]:
    """Có nên trả bài về nhãn cũ trong dòng sao lưu không (không đụng DB). Trả về (khôi phục, lý do): khi khôi phục thì lý do
    là lý do giữ của luật hiện tại (plain_mention, film_hashtag, cast...); khi bỏ qua là một trong "missing" (bài/phim không
    còn), "not_restorable" (new_label không phải nhãn ẩn hoặc old_label không phải nhãn hiện - tránh ẩn lại bài), "changed"
    (nhãn hiện tại khác new_label - đã có người đổi), "tracked" (bài booking đang theo dõi), "not_visible" (nhãn cũ rỗng nhưng
    bài không có keyword_match nên vẫn ẩn), "still_hidden" (luật hiện tại vẫn ẩn)."""

    if current is None or movie is None:
        return False, "missing"
    old_label = backup_row.get("old_label") or ""

    if (backup_row.get("new_label") or "") not in HIDDEN_LABELS or old_label not in VISIBLE_OLD_LABELS:
        return False, "not_restorable"

    if (current.get("relevance_label") or "") != backup_row["new_label"]:
        return False, "changed"

    if is_tracked(current, tracked_tokens or set()):
        return False, "tracked"

    if old_label == "" and int(current.get("keyword_match") or 0) <= 0:
        return False, "not_visible"
    reason, kept_by = decide(current, movie, False, other_titles)

    if reason is not None:
        return False, "still_hidden"

    return True, kept_by or "kept"


async def run_restore(csv_paths: list[Path], apply: bool, samples: int) -> None:
    """Đọc các CSV sao lưu, chạy lại luật hiện tại trên từng bài và trả về nhãn cũ cho bài giờ được giữ mà nhãn chưa bị đổi
    (restore_decision). Mặc định chỉ in thống kê theo phim / lý do giữ + bài mẫu; --apply ghi (kèm CSV sao lưu riêng)."""

    all_backup_rows = read_backup_rows(csv_paths)
    all_movies = await load_movies()
    titles = await load_all_titles()
    by_movie: dict[str, list[dict]] = {}

    for row in build_restore_plan(all_backup_rows):
        by_movie.setdefault(row["movie_id"], []).append(row)
    logger.info("relabel_cli_restore_plan", rows=len(all_backup_rows), movies=len(by_movie), apply=apply)
    totals: Counter[str] = Counter()
    kept_samples: list[SampleRow] = []
    backup = new_backup_path("relabel_restore") if apply else None

    for movie_id, rows in by_movie.items():
        movie = all_movies.get(movie_id)
        other_titles = other_titles_of(movie_id, titles)
        tokens = await load_tracked_tokens(movie_id) if movie else set()
        posts = await fetch_posts_by_id([row["post_id"] for row in rows])
        counts: Counter[str] = Counter()
        to_write: list[dict] = []

        for row in rows:
            current = posts.get(row["post_id"])
            restore, why = restore_decision(row, current, movie, other_titles, tokens)

            if not restore or current is None:
                counts["skipped_" + why] += 1
                continue
            counts["restore"] += 1
            counts["keep_" + why] += 1
            to_write.append(
                {
                    "post_id": row["post_id"],
                    "movie_id": movie_id,
                    "old_label": row["old_label"],
                    "old_labeled_at": row["old_labeled_at"],
                    "expected_label": row["expected_label"],
                    "current_label": current.get("relevance_label") or "",
                    "current_labeled_at": current.get("relevance_labeled_at") or "",
                    "reason": "restore:" + why,
                }
            )

            if movie is not None:
                kept_samples.append(sample_row(movie, current, f" [{why}]"))

        if apply and backup is not None and to_write:
            # Sao lưu nhãn HIỆN TẠI (đang ẩn) trước khi ghi, cùng định dạng để revert đưa lại nhãn ẩn.
            for i in range(0, len(to_write), CHUNK):
                chunk = to_write[i : i + CHUNK]
                backup_rows: list[dict] = []

                for item in chunk:
                    backup_rows.append(
                        {
                            "post_id": item["post_id"],
                            "movie_id": item["movie_id"],
                            "old_label": item["current_label"],
                            "old_labeled_at": item["current_labeled_at"],
                            "new_label": item["old_label"],
                            "reason": item["reason"],
                        }
                    )
                append_backup(backup, backup_rows)
                changed = await write_old_labels(chunk, conditional=True)
                counts["written"] += changed
                counts["write_skipped_label_changed"] += len(chunk) - changed
        totals.update(counts)
        title = movie["title"] if movie else movie_id
        logger.info("relabel_cli_restore_movie", movie=title, movie_id=movie_id, apply=apply, **counts)
    logger.info("relabel_cli_restore_totals", apply=apply, movies=len(by_movie), **totals)

    if apply:
        logger.info("relabel_cli_restored", planned=totals["restore"], changed=totals["written"])
    random.seed(7)
    log_samples("restore", kept_samples, samples)

    if backup is not None:
        logger.info("relabel_cli_backup", path=str(backup))


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

MODES = ("hashtag", "recompute", "wrongly-shown", "lift-hidden", "promote-uncertain", "restore", "revert")


def build_parser() -> argparse.ArgumentParser:
    """Bộ đọc tham số dòng lệnh."""

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", required=True, choices=MODES, help="chế độ chạy (xem đầu file)")
    parser.add_argument(
        "--movie-id", action="append", default=[], help="id phim (lặp lại hoặc cách nhau bằng dấu phẩy)"
    )
    parser.add_argument("--slug", action="append", default=[], help="slug phim (lặp lại hoặc cách nhau bằng dấu phẩy)")
    parser.add_argument(
        "--since", default=None, help="chỉ xét bài từ ngày này (ISO): posted_at; riêng lift-hidden là scraped_at"
    )
    parser.add_argument("--labeled-since", default=None, help="wrongly-shown: chỉ xét bài gán nhãn từ ngày này (ISO)")
    parser.add_argument(
        "--csv", action="append", default=[], help="file CSV sao lưu (revert: một file; restore: nhiều file)"
    )
    parser.add_argument(
        "--reasons", default=DEFAULT_LIFT_REASONS, help="lift-hidden: các lý do được nâng, cách nhau bằng phẩy"
    )
    parser.add_argument("--apply", action="store_true", help="ghi nhãn vào D1 (mặc định chỉ in)")
    parser.add_argument("--samples", type=int, default=30, help="in ngẫu nhiên N bài mẫu cho mỗi nhóm")
    parser.add_argument(
        "--kept-samples", type=int, default=20, help="hashtag: N bài giữ nhờ diễn viên / tác giả hay nhắc phim"
    )
    parser.add_argument("--batch", type=int, default=500, help="số bài mỗi trang đọc")

    return parser


def main() -> None:
    """Đọc tham số rồi chạy mode tương ứng."""

    global PAGE
    args = build_parser().parse_args()
    PAGE = max(50, args.batch)
    movie_ids = parse_csv_list(args.movie_id)
    slugs = parse_csv_list(args.slug)

    if args.mode == "hashtag":
        asyncio.run(run_hashtag(movie_ids, args.since, args.apply, args.samples, args.kept_samples))
    elif args.mode == "recompute":
        if not slugs:
            raise SystemExit("--mode recompute cần --slug")
        asyncio.run(run_recompute(slugs, args.since, args.apply, args.samples))
    elif args.mode == "wrongly-shown":
        asyncio.run(run_wrongly_shown(movie_ids, slugs, args.since, args.labeled_since, args.apply))
    elif args.mode == "lift-hidden":
        allowed = parse_csv_list([args.reasons])
        asyncio.run(run_lift_hidden(args.since or "2026-09-01", args.apply, args.samples, allowed, slugs))
    elif args.mode == "promote-uncertain":
        asyncio.run(run_promote_uncertain(movie_ids, args.since, args.apply, args.samples))
    elif args.mode == "restore":
        if not args.csv:
            raise SystemExit("--mode restore cần --csv")
        asyncio.run(run_restore([Path(value) for value in args.csv], args.apply, args.samples))
    else:
        if len(args.csv) != 1:
            raise SystemExit("--mode revert cần đúng một --csv")
        asyncio.run(run_revert(Path(args.csv[0]), args.apply))


if __name__ == "__main__":
    main()

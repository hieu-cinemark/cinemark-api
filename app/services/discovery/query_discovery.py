"""AI thêm câu truy vấn tìm kiếm Facebook/Threads cho từng phim, chạy cùng lượt khám phá hằng ngày (scheduler/discovery.py) mỗi
sáng. Mỗi phim trước đó chỉ có 1-2 câu truy vấn, mà ô tìm kiếm của Facebook/Threads chỉ trả một phần nhỏ bài cho mỗi
câu - mỗi câu khác nhau trả về một tập bài khác. Kompa (đo ~120 lần số bài của mình cho Trại Buôn Người)
đếm cả bài nhắc tên phim kèm từ ngữ cảnh phim (review, đi xem...) hoặc tên diễn viên.

1. Ứng viên: "phim <tên>", "review <tên>", "đi xem <tên>", "<diễn viên chính> <tên>" (QUERY_TEMPLATES, MAX_CAST).
2. Chỉ phim còn quanh thời gian chiếu (ACTIVE_BEFORE/AFTER_DAYS quanh released_at) - mỗi câu Facebook là một lượt quét
   60 ngày bằng tài khoản thật, nên không thêm cho phim đã hết chiếu.
3. AI đọc thông tin phim, chấm câu truy vấn: "film" khi kết quả tìm kiếm hầu hết sẽ là bài về đúng phim này.
4. Ràng buộc: "film" + confidence >= MIN_CONFIDENCE, tối đa MAX_ADDS_PER_MOVIE câu mỗi phim và MAX_ADDS_PER_RUN câu
   mỗi lượt; mỗi câu được thêm cho Facebook và Threads (nền tảng phim đang theo dõi). Không xếp crawl ngay - lịch crawl
   hằng ngày lấy chúng ở lượt kế tiếp (tránh dồn thêm hàng chục lượt quét Facebook cùng lúc).
5. Tự dọn: câu đã thêm PRUNE_AFTER_DAYS ngày mà đem về ít hơn MIN_NEW_POSTS bài MỚI (bài chưa có từ câu khác - posts
   chỉ lưu keyword_id của câu tìm ra đầu tiên) thì tắt. Không dọn câu của phim chưa chiếu / mới chiếu chưa đủ
   PRUNE_AFTER_DAYS ngày, và câu đã bị dọn của phim chưa chiếu được bật lại (_revive_upcoming,).

Quyết định nằm chung bảng hashtag_ai_decisions với tag "<nền tảng>:<câu không dấu>" (source "query")."""

from __future__ import annotations

import re
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import func, select

from app.ai.domain.movie_context import cast_list, movie_context_block
from app.ai.runtime import call_llm, parse_json_response
from app.clients.databases.d1 import D1Unavailable, d1_strict
from app.core.config import settings
from app.core.constants import META_PLATFORMS as PLATFORMS
from app.core.logging import get_logger
from app.core.time import VN_TZ, today_vn
from app.repositories.d1.movies.keywords import add_keyword, enable_keyword
from app.repositories.d1.posts.post_filters import relevant_post
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import keywords as keywords_table
from app.repositories.d1.tables import movies as movies_table
from app.repositories.d1.tables import posts
from app.services.crawl.posts.keyword_yield import keyword_yields
from app.services.discovery.decisions import (
    ALL_KEYWORDS,
    ENABLED_MOVIES,
    RECHECK_REJECTED_DAYS,
    decisions_table,
    record_decision,
)
from app.services.relevance.text_rules import normalize_title

logger = get_logger(__name__)

TASK = "query_discovery"
# Nền tảng được THÊM câu mới. Threads chỉ nhận câu THEO MẪU (QUERY_TEMPLATES): câu AI tự sinh cho Threads gần như không ra
# bài (log: "cừu Shaun Halloween", "Shaun quái thú", "Steve Cox Shaun"... 0-1 bài, 9-34 bài lạc đề mỗi câu) nên
# bị tắt hẳn ngày 19/10; bật lại cho câu theo mẫu từ 20/10. QUERY_DISCOVERY_THREADS=0 tắt Threads.
if not settings.query_discovery_threads:
    ADD_PLATFORMS = ("facebook",)
else:
    ADD_PLATFORMS = ("facebook", "threads")
TEMPLATE_ONLY_PLATFORMS = ("threads",)
# "trailer" / "suất chiếu sớm": giai đoạn hóng trước ngày chiếu, khi chưa ai "review" / "đi xem".
QUERY_TEMPLATES = ("phim {title}", "review {title}", "đi xem {title}", "{title} trailer", "{title} suất chiếu sớm")
MAX_CAST = 3
MIN_CONFIDENCE = 80
# Nâng 2026-10-16 (2 -> 4, 12 -> 30): câu kém đã tự bị tắt theo tỉ lệ liên quan (keyword_yield), nên thêm nhiều câu hơn
# để lấy nhiều bài nhất có thể.
MAX_ADDS_PER_MOVIE = 4
MAX_ADDS_PER_RUN = 30
# 45 (trước 30) - phim sắp chiếu cần câu tìm từ sớm để bắt giai đoạn hóng.
ACTIVE_BEFORE_DAYS = 45
ACTIVE_AFTER_DAYS = 45
# Tăng nhẹ Threads: quyết định duyệt câu lưu theo (phim, câu) không theo nền tảng, nên câu theo mẫu đã duyệt
# cho Facebook trước khi Threads được nhận câu lại (20/10) không bao giờ tới Threads. Mỗi lượt thêm bù tối đa chừng này câu
# (~20% số từ khoá Threads đang bật), ưu tiên phim gần ngày chiếu; câu kém vẫn bị _prune tắt như thường.
THREADS_BACKFILL_PER_RUN = settings.query_threads_backfill_per_run
THREADS_BACKFILL_PER_MOVIE = 2
PRUNE_AFTER_DAYS = 3
# Câu chạy được chừng này ngày (đã qua vài lượt crawl) mà chưa lưu bài nào và spider chưa thấy bài nào khớp -> tắt luôn.
EARLY_PRUNE_DAYS = 1
MIN_NEW_POSTS = 3

SYSTEM_PROMPT = """Bạn duyệt câu truy vấn TÌM KIẾM trên Facebook/Threads cho hệ thống theo dõi thảo luận về MỘT bộ phim chiếu rạp (PHIM MỤC TIÊU).
Hệ thống sẽ tự động tìm bằng mọi câu bạn chấp nhận và quét kết quả bằng tài khoản thật, nên câu kém sẽ tốn tài nguyên và kéo về bài rác.

Trả "film" khi phần lớn kết quả tìm kiếm của câu đó sẽ là bài nói về ĐÚNG phim này:
- tên phim kèm từ ngữ cảnh phim (phim, review, đi xem, rạp...) với tên phim đủ đặc trưng;
- tên diễn viên/đạo diễn THẬT SỰ có trong phim (đối chiếu Cast/Director) kèm tên phim.
Trả "ambiguous" khi tên phim trùng cụm từ thông dụng, tên bài hát, tiểu thuyết, game, phim/series khác (vd. "review Loạn Thế", "phim Người Được Chọn" có thể ra phim khác) và từ ngữ cảnh không đủ tách.
Trả "wrong" khi câu có người không thuộc phim, hoặc ghép sai.
Không chắc thì KHÔNG trả "film".

Trả về JSON hợp lệ, không bọc code block:
{"results":[{"query":"<đúng như được đưa>","verdict":"film|ambiguous|wrong","confidence":0-100,"reason":"một câu ngắn tiếng Việt"}]}"""


GENERATE_TASK = "query_generation"
MAX_GENERATED = 6
# Mỗi lần sinh câu mất ~150-170 giây và 11-15 nghìn token của AI - giới hạn số phim mỗi lượt, phim gần
# ngày chiếu nhất trước; phim còn lại chỉ xét câu theo mẫu và tới lượt ở các ngày sau.
MAX_GENERATE_PER_RUN = 6
SAMPLE_POSTS = 15
SAMPLE_DAYS = 14
# Câu AI đã thêm mà tỉ lệ bài liên quan dưới mức này (đủ mẫu) thì tắt - xem app/services/crawl/posts/keyword_yield.py.
PRUNE_BELOW_RATIO = 0.20
PRUNE_MIN_SAMPLE = 50

GENERATE_PROMPT = """Bạn đề xuất câu truy vấn TÌM KIẾM trên Facebook và Threads (tiếng Việt) để tìm bài khán giả nói về MỘT bộ phim chiếu rạp.
Bạn có thông tin phim và một số bài liên quan nhiều tương tác gần đây. Hãy đề xuất tối đa 6 câu ngắn (2-6 từ) mà kết quả
tìm kiếm phần lớn sẽ là bài về ĐÚNG phim này, nhưng KHÁC các câu đang có - để bắt thêm bài chưa tìm được:
- tên nhân vật, biệt danh, câu thoại/meme khán giả hay nhắc (lấy từ các bài mẫu), tên phim viết tắt khán giả hay dùng;
- tên đạo diễn/diễn viên chính KÈM tên phim hoặc tên nhân vật;
- tên phim kèm từ ngữ cảnh rạp chiếu (suất chiếu, ra rạp, lịch chiếu, trailer...).
KHÔNG dùng hashtag (#), không dùng cụm quá chung (vd. "phim hay", "phim kinh dị"), không dùng tên người không có trong phim.
Tên phim trùng cụm từ thông dụng thì luôn ghép thêm ngữ cảnh phim hoặc tên diễn viên.

Trả về JSON hợp lệ, không bọc code block: {"queries": ["...", "..."]}"""


async def _sample_posts(movie_id: str) -> list[str]:
    """Bài liên quan nhiều tương tác nhất của phim gần đây (mọi nền tảng) - gợi ý cho AI các cách khán giả gọi phim. Trả về
    list nội dung đã gộp khoảng trắng (cắt 240 ký tự).

    Args:
        movie_id: Mã định danh phim.
    """
    since = (datetime.now(tz=UTC) - timedelta(days=SAMPLE_DAYS)).isoformat()
    post_alias = posts.alias("p")
    score = (
        func.coalesce(post_alias.c.like_count, 0)
        + 3 * func.coalesce(post_alias.c.reply_count, 0)
        + func.coalesce(post_alias.c.repost_count, 0)
    )
    rows = (
        await d1_exec(
            select(func.substr(post_alias.c.content, 1, 240).label("content"))
            .where(
                post_alias.c.movie_id == movie_id,
                post_alias.c.posted_at >= since,
                relevant_post(post_alias),
                func.length(post_alias.c.content) >= 30,
            )
            .order_by(score.desc())
            .limit(SAMPLE_POSTS),
            quiet=True,
            timeout=60.0,
        )
        or []
    )
    contents = []

    for row in rows:
        if row.get("content"):
            contents.append(" ".join(str(row["content"]).split()))

    return contents


async def _generate_queries(movie: dict[str, Any], existing: list[str]) -> list[str]:
    """AI đề xuất câu tìm kiếm mới (dạng chữ) từ thông tin phim + bài mẫu. Lỗi -> [] (chỉ còn câu theo mẫu). Trả về tối đa
    MAX_GENERATED câu đã làm sạch."""
    samples = await _sample_posts(movie["id"])
    existing_text = ", ".join(existing[:20]) or "(chưa có)"
    sample_lines = []

    for text in samples:
        sample_lines.append(f"- {text}")
    user = f"{movie_context_block(movie)}\nCâu đang có: {existing_text}\n\nBài mẫu:\n" + "\n".join(sample_lines)
    raw = await call_llm(task=GENERATE_TASK, system_prompt=GENERATE_PROMPT, user_prompt=user, max_tokens=4000)
    parsed = parse_json_response(raw)
    queries = None

    if isinstance(parsed, dict):
        queries = parsed.get("queries")

    if not isinstance(queries, list):
        queries = []

    result = []

    for query in queries:
        text = " ".join(str(query).split()).strip(" .,-")

        if text and not text.startswith("#") and 2 <= len(text.split()) <= 8 and len(text) <= 80:
            result.append(text)

    return result[:MAX_GENERATED]


def _key(value: str) -> str:
    """Khoá so sánh câu truy vấn: tên đã chuẩn hoá, bỏ khoảng trắng. Trả về chuỗi."""

    return normalize_title(value).replace(" ", "")


def _search_title(title: str) -> str:
    """Tên phim để gõ vào ô tìm kiếm: bỏ phần trong ngoặc ("QUỶ ĂN TẠNG 4: HỔ TINH (Tee Yod)").

    Args:
        title: Tiêu đề của mục đang xử lý.
    """

    return re.sub(r"\s*\([^)]*\)", "", title).strip()


def candidate_queries(movie: dict[str, Any]) -> list[str]:
    """Câu truy vấn ứng viên của phim: theo QUERY_TEMPLATES rồi "<diễn viên> <tên>" cho MAX_CAST diễn viên đầu. Trả về
    list không trùng, rỗng nếu phim không có tên."""
    title = _search_title(str(movie.get("title") or ""))

    if not title:
        return []
    queries = []

    for template in QUERY_TEMPLATES:
        queries.append(template.format(title=title))

    for actor in cast_list(movie.get("cast"))[:MAX_CAST]:
        queries.append(f"{actor} {title}")

    return list(dict.fromkeys(queries))


def _days_from_release(movie: dict[str, Any], now: datetime) -> float:
    """Khoảng cách (giây, luôn dương) từ ngày khởi chiếu tới `now`; phim chưa có ngày hợp lệ thì vô cực (xếp cuối). Trả về
    float."""

    try:
        day = datetime.fromisoformat(str(movie.get("released_at") or "")[:10]).replace(tzinfo=UTC)
    except ValueError:
        return float("inf")

    return abs((day - now).total_seconds())


def _active(movie: dict[str, Any], now: datetime) -> bool:
    """Phim còn quanh thời gian chiếu (ACTIVE_BEFORE/AFTER_DAYS quanh released_at) không; chưa có ngày chiếu thì vẫn xét.
    Trả về True/False."""
    released = str(movie.get("released_at") or "")[:10]

    try:
        day = datetime.fromisoformat(released).replace(tzinfo=UTC)
    except ValueError:
        return True  # chưa có ngày chiếu: vẫn xét

    return now - timedelta(days=ACTIVE_AFTER_DAYS) <= day <= now + timedelta(days=ACTIVE_BEFORE_DAYS)


async def _ask_ai(movie: dict[str, Any], queries: list[str], other_titles: Iterable[str]) -> dict[str, dict[str, Any]]:
    """Hỏi AI chấm từng câu truy vấn của phim. Trả về {khoá câu (_key): {verdict, confidence, reason}} cho các câu AI trả
    verdict hợp lệ (film / ambiguous / wrong)."""
    others = []

    for other_title in other_titles:
        if other_title != movie.get("title"):
            others.append(other_title)
    others = others[:40]
    query_lines = []

    for query in queries:
        query_lines.append(f"- {query}")
    user = (
        f"{movie_context_block(movie)}\n"
        f"Các phim khác đang theo dõi: {', '.join(others)}\n\n"
        "Các câu tìm kiếm cần chấm:\n" + "\n".join(query_lines)
    )
    raw = await call_llm(task=TASK, system_prompt=SYSTEM_PROMPT, user_prompt=user, max_tokens=6000)
    parsed = parse_json_response(raw)
    results = None

    if isinstance(parsed, dict):
        results = parsed.get("results")

    if not isinstance(results, list):
        results = []

    out: dict[str, dict[str, Any]] = {}

    for entry in results:
        if not isinstance(entry, dict):
            continue
        key = _key(str(entry.get("query") or ""))
        verdict = str(entry.get("verdict") or "").strip().lower()

        if key and verdict in {"film", "ambiguous", "wrong"}:
            try:
                confidence = max(0, min(100, int(float(entry.get("confidence") or 0))))
            except TypeError, ValueError:
                confidence = 0
            out[key] = {"verdict": verdict, "confidence": confidence, "reason": str(entry.get("reason") or "")}

    return out


async def _prune(dry_run: bool) -> int:
    """Tắt các câu AI đã thêm mà không hiệu quả (ra quá ít bài mới, hoặc tỉ lệ bài liên quan thấp) và ghi quyết định
    "pruned". `dry_run` chỉ ghi log. Trả về số câu bị dọn."""
    now = datetime.now(tz=UTC)
    full_cutoff = (now - timedelta(days=PRUNE_AFTER_DAYS)).isoformat()
    cutoff = (now - timedelta(days=EARLY_PRUNE_DAYS)).isoformat()
    decision_cols = decisions_table.c
    found = select(func.count()).where(posts.c.keyword_id == decision_cols.keyword_id).scalar_subquery()
    released = select(movies_table.c.released_at).where(movies_table.c.id == decision_cols.movie_id).scalar_subquery()
    selected_columns = []

    for name in ("movie_id", "tag", "display", "source", "seen", "keyword_id", "decided_at"):
        selected_columns.append(decision_cols[name])
    rows = await d1_exec(
        select(
            *selected_columns,
            found.label("found"),
            released.label("released_at"),
        ).where(
            decision_cols.source == "query",
            decision_cols.status == "added",
            decision_cols.decided_at < cutoff,
            decision_cols.keyword_id.is_not(None),
        )
    )
    yields: dict[str, dict[str, Any]] = {}

    for platform in PLATFORMS:
        try:
            yields.update(await keyword_yields(platform))
        except Exception as exc:  # noqa: BLE001 - không đo được thì chỉ dọn theo số bài mới như trước
            logger.warning("query_ai_yield_failed", platform=platform, error=exc)
    pruned = 0
    # Phim chưa chiếu (hoặc mới chiếu chưa đủ PRUNE_AFTER_DAYS ngày) ít bài là bình thường - không dọn; câu 0 bài đã được
    # keyword_yield cho cào thưa (mỗi ZERO_EVERY_DAYS ngày) nên không tốn nhiều.
    grace_until = (now - timedelta(days=PRUNE_AFTER_DAYS)).astimezone(VN_TZ).date().isoformat()

    for row in rows or []:
        if str(row.get("released_at") or "")[:10] > grace_until:
            continue
        stats = yields.get(str(row["keyword_id"])) or {}
        found = int(row.get("found") or 0)

        if str(row.get("decided_at") or "") >= full_cutoff:
            # Chưa đủ PRUNE_AFTER_DAYS ngày: chỉ tắt sớm câu hoàn toàn không ra gì.
            if found or stats.get("matched", 0):
                continue
            junk = False
            early = True
        else:
            junk = stats.get("sample", 0) >= PRUNE_MIN_SAMPLE and stats.get("ratio", 1) < PRUNE_BELOW_RATIO
            early = False
            if found >= MIN_NEW_POSTS and not junk:
                continue
        pruned += 1
        logger.info(
            "query_ai_pruned", movie_id=row["movie_id"], query=row["display"], found=row["found"], dry_run=dry_run
        )

        if dry_run:
            continue
        await enable_keyword(row["keyword_id"], False)

        if junk:
            reason = f"tỉ lệ bài liên quan chỉ {round(stats['ratio'] * 100)}% trên {stats['sample']} bài"
        elif early:
            reason = f"{EARLY_PRUNE_DAYS} ngày không ra bài nào khớp ({stats.get('dropped', 0)} bài lạc đề)"
        else:
            reason = f"{PRUNE_AFTER_DAYS} ngày chỉ đem về {row['found']} bài mới"
        await record_decision(row["movie_id"], row, {"reason": reason}, "pruned", row["keyword_id"])

    return pruned


async def _revive_upcoming(dry_run: bool) -> int:
    """Bật lại câu mà lượt dọn đã tắt (status 'pruned') của phim CHƯA CHIẾU - trước 20/10/2026 câu của phim sắp chiếu bị tắt
    sau 1 ngày vì chưa có bài. Câu người vận hành tắt không có quyết định 'pruned' nên không bị đụng tới."""
    today = today_vn().isoformat()
    decision_cols = decisions_table.c
    movie_cols = movies_table.c
    keyword_cols = keywords_table.c
    rows = await d1_exec(
        select(
            decision_cols.movie_id,
            decision_cols.tag,
            decision_cols.display,
            decision_cols.source,
            decision_cols.seen,
            decision_cols.keyword_id,
            movie_cols.title,
        )
        .select_from(
            decisions_table.join(movies_table, movie_cols.id == decision_cols.movie_id).join(
                keywords_table, keyword_cols.id == decision_cols.keyword_id
            )
        )
        .where(
            decision_cols.source == "query",
            decision_cols.status == "pruned",
            movie_cols.enabled == 1,
            movie_cols.released_at > today,
            keyword_cols.enabled == 0,
        )
    )
    revived = 0

    for row in rows or []:
        platform = str(row["tag"]).split(":", 1)[0]

        if platform in TEMPLATE_ONLY_PLATFORMS:
            template_keys = set()
            for template_query in candidate_queries({"title": row["title"]}):
                template_keys.add(_key(template_query))
            if _key(row["display"]) not in template_keys:
                continue
        revived += 1
        logger.info("query_ai_revived", movie_id=row["movie_id"], query=row["display"], dry_run=dry_run)

        if dry_run:
            continue
        await enable_keyword(row["keyword_id"], True)
        await record_decision(row["movie_id"], row, {"reason": "bật lại: phim chưa chiếu"}, "added", row["keyword_id"])

    return revived


def _movie_keyword_keys(movie_id: str, keywords: list[dict[str, Any]]) -> tuple[set[str], dict[str, str]]:
    """Từ khoá của một phim: (khoá các câu Threads đang có, {khoá: câu gốc} của các câu Facebook đang bật). Trả về tuple."""
    threads_keys = set()
    facebook_texts = {}

    for keyword in keywords:
        if keyword["movie_id"] != movie_id:
            continue

        if keyword["platform"] == "threads":
            threads_keys.add(_key(keyword["keyword"]))

        if keyword["platform"] == "facebook" and keyword.get("enabled", 1):
            facebook_texts[_key(keyword["keyword"])] = keyword["keyword"]

    return threads_keys, facebook_texts


def _approved_decisions(
    decisions: list[dict[str, Any]],
) -> tuple[dict[tuple[str, str], dict[str, Any]], set[tuple[str, str]]]:
    """Từ các quyết định đã ghi: (câu Facebook AI chấm "film" theo (movie_id, khoá câu), các (movie_id, tag) đã có cho Threads)."""
    approved = {}
    threads_tags = set()

    for decision in decisions:
        if decision["tag"].startswith("facebook:") and decision.get("verdict") == "film":
            approved[(decision["movie_id"], decision["tag"].split(":", 1)[-1])] = decision

        if decision["tag"].startswith("threads:"):
            threads_tags.add((decision["movie_id"], decision["tag"]))

    return approved, threads_tags


def _active_movies_by_release(movies: list[dict[str, Any]], now: datetime) -> list[dict[str, Any]]:
    """Các phim đang hoạt động (_active), xếp theo số ngày tới/sau ngày chiếu tăng dần (gần ngày chiếu trước)."""
    active_movies = []

    for movie in movies:
        if _active(movie, now):
            active_movies.append(movie)
    active_movies.sort(key=lambda movie: _days_from_release(movie, now))

    return active_movies


async def _backfill_movie(
    movie: dict[str, Any],
    own: set[str],
    facebook: dict[str, str],
    approved: dict[tuple[str, str], dict[str, Any]],
    threads_tags: set[tuple[str, str]],
    added_before: int,
    dry_run: bool,
) -> int:
    """Thêm cho Threads các câu theo mẫu của một phim mà Facebook đã dùng. `added_before` là số câu đã thêm ở các phim trước
    (để tính trần THREADS_BACKFILL_PER_RUN). Trả về số câu đã (hoặc sẽ, nếu dry_run) thêm cho phim này."""
    title = _search_title(str(movie.get("title") or ""))
    template_queries = []

    if title:
        for template in QUERY_TEMPLATES:
            template_queries.append(template.format(title=title))

    added_for_movie = 0

    for query in template_queries:
        key = _key(query)
        decision = approved.get((movie["id"], key))

        if decision is None and key in facebook:
            decision = {"display": facebook[key], "confidence": None}

        if decision is None or key in own or (movie["id"], f"threads:{key}") in threads_tags:
            continue

        if added_for_movie >= THREADS_BACKFILL_PER_MOVIE or added_before + added_for_movie >= THREADS_BACKFILL_PER_RUN:
            break
        added_for_movie += 1
        logger.info("query_threads_backfill", movie=movie["title"], query=decision["display"], dry_run=dry_run)

        if dry_run:
            continue
        keyword_id = await add_keyword(movie["id"], "threads", decision["display"])
        candidate = {"tag": f"threads:{key}", "display": decision["display"], "source": "query", "seen": 0}
        verdict = {
            "verdict": "film",
            "confidence": decision.get("confidence"),
            "reason": "thêm bù cho Threads (đã duyệt cho Facebook)",
        }
        await record_decision(movie["id"], candidate, verdict, "added", keyword_id)

    return added_for_movie


async def _backfill_threads_templates(
    movies: list[dict[str, Any]],
    keywords: list[dict[str, Any]],
    decisions: list[dict[str, Any]],
    now: datetime,
    dry_run: bool,
) -> int:
    """Thêm cho Threads các câu theo mẫu (QUERY_TEMPLATES, không gồm câu diễn viên) đã dùng cho Facebook của cùng phim - AI
    đã chấm "film", hoặc là từ khoá Facebook đang bật (thường "phim <tên>" người vận hành thêm, không qua quyết định nào -
    chính mẫu ra nhiều bài nhất trên Threads) - khi phim đang theo dõi Threads mà chưa có câu đó. Trả về số câu đã (hoặc sẽ,
    nếu dry_run) thêm."""

    if "threads" not in ADD_PLATFORMS or THREADS_BACKFILL_PER_RUN <= 0:
        return 0

    approved, threads_tags = _approved_decisions(decisions)
    added = 0

    for movie in _active_movies_by_release(movies, now):
        if added >= THREADS_BACKFILL_PER_RUN:
            break

        own, facebook = _movie_keyword_keys(movie["id"], keywords)

        if not own:
            continue  # phim không theo dõi Threads

        added += await _backfill_movie(movie, own, facebook, approved, threads_tags, added, dry_run)

    return added


def _platforms_of(own_keywords: list[dict[str, Any]]) -> list[str]:
    """Nền tảng trong ADD_PLATFORMS mà phim đang có từ khoá (theo thứ tự ADD_PLATFORMS). Trả về list tên nền tảng."""
    platforms = []

    for platform in ADD_PLATFORMS:
        for keyword in own_keywords:
            if keyword["platform"] == platform:
                platforms.append(platform)
                break

    return platforms


async def _queries_for_movie(
    movie: dict[str, Any], own: list[dict[str, Any]], can_generate: bool, decided: set[tuple[str, str]]
) -> tuple[list[str], set[str], int]:
    """Các câu truy vấn mới cần hỏi AI cho một phim: câu theo mẫu + câu AI sinh thêm (nếu can_generate), bỏ câu đã là từ
    khoá của phim hoặc đã có quyết định. `own`: từ khoá hiện có của phim. Trả về (câu cần hỏi, tập khoá câu theo mẫu, số
    câu AI sinh)."""
    # Đã là từ khoá của phim (mọi trạng thái - người vận hành đã tắt/xoá thì không thêm lại) hoặc đã quyết trước đó.
    # Chỉ từ khoá tìm kiếm FB/Threads: hashtag TikTok "#phimbosuabay" chuẩn hoá trùng "phim Bò Sữa Bay" và trước 24/10/2026
    # chặn câu "phim <tên>" - mẫu ra nhiều bài nhất trên Threads - không bao giờ được xét.
    existing = set()

    for keyword in own:
        if keyword["platform"] in PLATFORMS:
            existing.add(_key(keyword["keyword"]))

    generated: list[str] = []

    if can_generate:
        own_keyword_texts = []

        for keyword in own:
            own_keyword_texts.append(keyword["keyword"])

        try:
            generated = await _generate_queries(movie, own_keyword_texts)
        except Exception as exc:  # noqa: BLE001 - AI sinh câu lỗi: vẫn xét các câu theo mẫu
            logger.warning("query_ai_generate_failed", movie_id=movie["id"], error=exc)

    template_queries = candidate_queries(movie)
    templated = set()

    for query in template_queries:
        templated.add(_key(query))
    queries = []

    for query in dict.fromkeys([*template_queries, *generated]):
        if _key(query) in existing:
            continue

        if (movie["id"], _key(query)) in decided:
            continue
        queries.append(query)

    return queries, templated, len(generated)


def _decided_keys(decisions: list[dict[str, Any]], recheck_before: str) -> set[tuple[str, str]]:
    """Các cặp (movie_id, khoá câu) đã có quyết định và chưa cần xét lại: mọi quyết định trừ câu bị loại từ trước mốc
    `recheck_before`. Trả về set."""
    decided = set()

    for decision in decisions:
        if decision["status"] != "rejected" or str(decision["decided_at"]) >= recheck_before:
            decided.add((decision["movie_id"], decision["tag"].split(":", 1)[-1]))

    return decided


async def _load_decisions() -> list[dict[str, Any]]:
    """Mọi quyết định đã ghi của nguồn "query" (cột cần cho việc loại câu đã xét).

    Raises:
        D1Unavailable: không đọc được D1 - dừng lượt chạy, vì coi là "chưa có quyết định nào" sẽ hỏi AI lại mọi câu.
    """
    decision_cols = decisions_table.c
    column_names = ("movie_id", "tag", "display", "status", "verdict", "confidence", "decided_at")
    selected_columns = []

    for column_name in column_names:
        selected_columns.append(decision_cols[column_name])

    with d1_strict():
        rows = await d1_exec(select(*selected_columns).where(decision_cols.source == "query"), quiet=True)

    if rows is None:
        raise D1Unavailable("query_discovery_decisions_read_failed")

    return rows


def _generate_for_ids(movies: list[dict[str, Any]], now: datetime, movie_id: str | None) -> set[str]:
    """Id các phim được AI sinh câu mới trong lượt này: tối đa MAX_GENERATE_PER_RUN phim đang hoạt động gần ngày chiếu nhất
    (chỉ xét phim `movie_id` nếu có)."""
    active = []

    for movie in movies:
        if _active(movie, now) and (not movie_id or movie["id"] == movie_id):
            active.append(movie)
    active.sort(key=lambda movie: _days_from_release(movie, now))
    generate_for = set()

    for movie in active[:MAX_GENERATE_PER_RUN]:
        generate_for.add(movie["id"])

    return generate_for


async def _discover_for_movie(
    movie: dict[str, Any],
    keywords: list[dict[str, Any]],
    generate_for: set[str],
    decided: set[tuple[str, str]],
    titles: list[str],
    stats: dict[str, Any],
    dry_run: bool,
) -> None:
    """Một phim trong lượt: lấy câu mới cần hỏi, hỏi AI rồi áp phán quyết. Cập nhật `stats` tại chỗ; phim không có từ khoá
    ở nền tảng nào, không có câu mới, hoặc AI lỗi thì dừng sớm."""
    own = []

    for keyword in keywords:
        if keyword["movie_id"] == movie["id"]:
            own.append(keyword)
    platforms = _platforms_of(own)

    if not platforms:
        return
    stats["movies"] += 1

    queries, templated, generated_count = await _queries_for_movie(movie, own, movie["id"] in generate_for, decided)
    stats["generated"] = stats.get("generated", 0) + generated_count

    if not queries:
        return
    stats["candidates"] += len(queries)

    try:
        verdicts = await _ask_ai(movie, queries, titles)
    except Exception as exc:  # noqa: BLE001 - AI tắt/lỗi: phim này để lượt sau
        stats["failed"] += 1
        logger.warning("query_ai_review_failed", movie_id=movie["id"], error=exc)
        return
    stats["asked"] += 1

    await _apply_verdicts(movie, queries, verdicts, platforms, templated, stats, dry_run)


async def run_query_discovery(*, dry_run: bool = False, movie_id: str | None = None) -> dict[str, Any]:
    """Chạy một lượt AI thêm câu truy vấn tìm kiếm Facebook/Threads cho các phim đang hoạt động (ưu tiên phim gần ngày
    chiếu, tối đa `MAX_GENERATE_PER_RUN` phim sinh câu mới), hỏi AI chấm từng câu, thêm từ khoá cho nền tảng tương
    ứng và ghi quyết định. `dry_run` chỉ ghi log. Trả thống kê lượt chạy."""
    pruned = await _prune(dry_run)
    revived = await _revive_upcoming(dry_run)
    now = datetime.now(tz=UTC)
    movies = await d1_exec(ENABLED_MOVIES, quiet=True) or []
    keywords = await d1_exec(ALL_KEYWORDS, quiet=True) or []
    decisions = await _load_decisions()
    recheck_before = (now - timedelta(days=RECHECK_REJECTED_DAYS)).isoformat()
    decided = _decided_keys(decisions, recheck_before)

    if movie_id:
        backfilled = 0
    else:
        backfilled = await _backfill_threads_templates(movies, keywords, decisions, now, dry_run)
    titles = []

    for movie in movies:
        if movie.get("title"):
            titles.append(movie["title"])

    stats = {
        "movies": 0,
        "candidates": 0,
        "asked": 0,
        "added": 0,
        "rejected": 0,
        "pruned": pruned,
        "revived": revived,
        "threads_backfilled": backfilled,
        "failed": 0,
    }

    generate_for = _generate_for_ids(movies, now, movie_id)

    for movie in movies:
        if movie_id and movie["id"] != movie_id:
            continue

        if not _active(movie, now) or stats["added"] >= MAX_ADDS_PER_RUN:
            continue
        await _discover_for_movie(movie, keywords, generate_for, decided, titles, stats, dry_run)
    logger.info("query_ai_discovery_finished", dry_run=dry_run, telegram=bool(stats["added"]) and not dry_run, **stats)

    return stats


async def _apply_verdicts(
    movie: dict[str, Any],
    queries: list[str],
    verdicts: dict[str, dict[str, Any]],
    platforms: list[str],
    templated: set[str],
    stats: dict[str, Any],
    dry_run: bool,
) -> None:
    """Áp phán quyết của AI cho các câu của một phim: câu "film" đủ tự tin và còn hạn mức thì thêm từ khoá cho từng nền
    tảng, câu bị loại thì ghi quyết định "rejected". Cập nhật `stats` (added, rejected) tại chỗ. Không trả gì."""

    def confidence_of(query: str) -> int:
        """Độ tự tin AI của câu (0 nếu không có phán quyết), để xếp câu tự tin nhất trước.

        Args:
            query: Chuỗi truy vấn.
        """

        return verdicts.get(_key(query), {}).get("confidence") or 0

    added_here = 0

    for query in sorted(queries, key=lambda query: -confidence_of(query)):
        verdict = verdicts.get(_key(query))

        if verdict is None:
            continue
        accept = (
            verdict["verdict"] == "film"
            and verdict["confidence"] >= MIN_CONFIDENCE
            and added_here < MAX_ADDS_PER_MOVIE
            and stats["added"] < MAX_ADDS_PER_RUN
        )
        logger.info("query_ai_decision", movie=movie["title"], query=query, accept=accept, dry_run=dry_run, **verdict)

        if not accept and verdict["verdict"] == "film":
            continue  # đủ ý nhưng vượt hạn mức/độ tự tin: lượt sau xét lại

        if accept:
            added_here += 1
            stats["added"] += 1
        else:
            stats["rejected"] += 1

        if dry_run:
            continue

        if accept:
            status = "added"
        else:
            status = "rejected"

        for platform in platforms:
            if platform in TEMPLATE_ONLY_PLATFORMS and _key(query) not in templated:
                continue
            candidate = {"tag": f"{platform}:{_key(query)}", "display": query, "source": "query", "seen": 0}
            keyword_id = None
            if accept:
                keyword_id = await add_keyword(movie["id"], platform, query)
            await record_decision(movie["id"], candidate, verdict, status, keyword_id)

"""Dữ liệu cho báo cáo Social Topic: mẫu bình luận/bài, thống kê khía cạnh, đếm cảm xúc và ghi báo cáo.

Tách từ store.py cũ (17/11/2026); store.py đã xoá, code import thẳng từ module này.
"""

from __future__ import annotations

import asyncio
import math
import random
import re
import uuid
from collections import Counter
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import Select, func, insert, literal_column, select, text, update
from sqlalchemy.sql import ClauseElement

from app.ai.domain.aspects import ASPECTS, DISCUSSION_ONLY_ASPECTS, STAGES, clamp_stage, watched_from
from app.ai.tasks.comments.sentiment_rules import rule_sentiment
from app.clients.databases.d1 import _configured
from app.core.jsonutil import loads_or_none
from app.core.logging import get_logger
from app.core.time import today_vn
from app.repositories.d1.authors.author_reputation import reputable_authors
from app.repositories.d1.posts.post_filters import MIN_CONTENT_LENGTH, relevant_post
from app.repositories.d1.posts.post_matching import movie_hashtag_present
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import author_reputation, keywords, movie_measure_settings, movies, social_topic_reports
from app.repositories.d1.tables import comments as comments_table
from app.repositories.d1.tables import posts as posts_table

logger = get_logger(__name__)


# Dưới số comment đã phân loại này, scripts/jobs/social_topic_reports.py bỏ qua hẳn
# một phim (quá ít tín hiệu để gom topic có ý nghĩa) - chỉnh thoải mái, không suy ra
# từ đâu cả.
MIN_COMMENTS_FOR_REPORT = 15

# Trần số comment đưa vào một lời gọi AI gom topic - giữ prompt (và lượng token suy
# luận của model) có giới hạn bất kể số comment của phim lớn tới đâu. Xếp hạng theo
# tương tác trước, nên nếu phim có nhiều comment đã phân loại hơn mức này thì những
# comment có tín hiệu cao nhất là những comment được giữ lại. Nâng 400 -> 800
# cùng lúc bỏ khỏi mẫu các comment không mang ý kiến (chỉ tag bạn bè/emoji/quá ngắn - xem
# rule_sentiment) và comment bị gắn not_related, nên 800 chỗ đều là comment có nội dung. Nâng 800 -> 2000 (
# Bee claude-opus-4-8 viết report): 800 chỉ là ~2% bình luận của phim lớn (Trại Buôn Người ~43k), chủ đề nhỏ bị sót.
# Tỉ lệ cảm xúc / khía cạnh vẫn tính trên toàn bộ bình luận (SQL) - mẫu chỉ phục vụ chủ đề / trích dẫn / nhận định.
REPORT_COMMENT_SAMPLE_SIZE = 2000

# Mỗi khía cạnh x chiều (vd. "dien_vien:-") được giữ trước chừng này comment trong mẫu, rồi mới rút phần còn lại theo tỉ
# lệ - để khía cạnh ít người nhắc (âm nhạc, kỹ xảo...) vẫn có mặt cho AI gom thành chủ đề.
REPORT_ASPECT_RESERVE = 12

# Tối đa bấy nhiêu comment của cùng một bài trong mẫu - comment tới theo thứ tự tương tác,
# nên không có trần này một bài viral có thể chiếm phần lớn mẫu và AI chỉ thấy một cuộc
# thảo luận.
REPORT_COMMENTS_PER_POST = 15

# Số bài viết của khán giả (rút ngẫu nhiên, cùng cổng liên quan với mẫu comment) đưa vào lời gọi
# gom topic như một nguồn ý kiến riêng - trên Threads/TikTok bản thân bài viết thường chính là ý
# kiến của khán giả về phim, không chỉ là chỗ chứa comment.
REPORT_POST_SAMPLE_SIZE = 150

# Tác giả là "kênh" (studio, trang showbiz/tin phim - bài của họ chỉ làm ngữ cảnh, không phải ý
# kiến khán giả) khi đã đăng về >= CHANNEL_MIN_MOVIES phim khác nhau, hoặc >= CHANNEL_MIN_POSTS
# bài về cùng một phim. Đo 2026-10-07 với "Hoàng Hậu Cuối Cùng": 463/674 tác giả chỉ có 1 bài;
# trang chính thức của phim có 27 bài, galaxystudiovn 92.
CHANNEL_MIN_MOVIES = 3
CHANNEL_MIN_POSTS = 4

# Bài viết đưa cho AI được cắt tới bấy nhiêu ký tự - đủ để hiểu bài nói gì mà không để vài
# bài dài chiếm hết prompt.
REPORT_POST_TEXT_CHARS = 400

# Comment bị bộ phân loại (batch 2026-09-24) gắn là không nói về phim - loại khỏi cả mẫu lẫn
# tỉ lệ cảm xúc. Comment chưa có nhãn (NULL) vẫn được tính.
# Giữ dạng text() vì điều kiện này nằm trong câu ghép với cột của bảng comments (alias c).
_COMMENT_ABOUT_MOVIE_SQL = text("(c.relevance_label IS NULL OR c.relevance_label != 'not_related')")


_SENTIMENT_BUCKETS = ("positive", "negative", "neutral")


def _normalize_comment_text(message: str) -> str:
    """Thu gọn một comment thành key khử trùng - chữ thường, gộp khoảng trắng. Bắt được các
    bản copy-paste giống hệt/gần giống hệt (trại spam, nhóm bot đăng lại cùng một câu
    dưới nhiều bài) mà không tốn chi phí/độ phức tạp của so khớp mờ thật sự - xem
    docstring của get_report_sample_for_movie để biết vì sao điều này quan trọng với một
    mẫu mà LLM coi là đại diện.

    Args:
        message: Nội dung thông điệp.
    """
    # bỏ dấu câu / emoji và rút chữ kéo dài - "Phim hay quá!!!", "phim hayyy quá 😍" là một ý.
    text = re.sub(r"[^\w\s]", " ", message.casefold())
    text = re.sub(r"(\w)\1{2,}", r"\1", text)

    return " ".join(text.split())


def _aspect_tags(raw: Any) -> list[str]:
    """Cột comments.aspects (JSON ["dien_vien:+", ...]) -> danh sách tag; hỏng / trống -> [].

    Args:
        raw: Giá trị thô từ nguồn dữ liệu.
    """

    if not raw:
        return []
    tags = loads_or_none(raw, source="report_data.aspects") if isinstance(raw, str) else raw

    if not isinstance(tags, list):
        return []
    result = []

    for tag in tags:
        if isinstance(tag, str):
            result.append(str(tag))

    return result


def _stratified_sample(by_sentiment: dict[str, list[dict[str, Any]]], limit: int) -> list[dict[str, Any]]:
    """Chọn `limit` dòng từ by_sentiment (trong mỗi nhóm lấy từ đầu danh sách - chỗ gọi đã
    xáo ngẫu nhiên), giữ đúng tỉ lệ thật của từng nhóm trong tập ứng viên, không chỉ lấy nhóm
    nào tình cờ có comment ồn ào/nhiều like nhất. Kết quả xếp theo like để dễ đọc. Xem
    docstring của get_report_sample_for_movie để biết vì sao mẫu top-N theo tương tác làm
    lệch lời gọi gom topic/narrative."""
    total = 0

    for rows in by_sentiment.values():
        total += len(rows)

    if total <= limit:
        combined = []

        for rows in by_sentiment.values():
            combined.extend(rows)
        combined.sort(key=lambda row: row.get("reactions_count") or 0, reverse=True)

        return combined

    # Phương pháp phần dư lớn nhất: hạn mức theo đúng tỉ lệ thật hiếm khi là số nguyên,
    # nên làm tròn xuống phần của mỗi nhóm, rồi chia vài chỗ còn dư cho các nhóm có phần
    # lẻ lớn nhất - giữ sum(quotas) == limit chính xác.
    raw_quotas = {}
    quotas = {}

    for sentiment, rows in by_sentiment.items():
        raw_quotas[sentiment] = (len(rows) / total) * limit
        quotas[sentiment] = int(raw_quotas[sentiment])
    remainder = limit - sum(quotas.values())
    by_fraction = sorted(by_sentiment, key=lambda sentiment: raw_quotas[sentiment] - quotas[sentiment], reverse=True)

    for sentiment in by_fraction[:remainder]:
        quotas[sentiment] += 1

    selected: list[dict[str, Any]] = []
    shortfall = 0

    for sentiment, rows in by_sentiment.items():
        take = min(quotas[sentiment], len(rows))
        selected.extend(rows[:take])
        shortfall += quotas[sentiment] - take

    if shortfall > 0:
        # Một nhóm không đủ hạn mức (quá ít tín hiệu thật ở cảm xúc đó) - bù bằng các ứng viên
        # chưa được chọn (giữ thứ tự ngẫu nhiên của chỗ gọi), để mẫu vẫn dài đúng `limit` mỗi
        # khi tổng các nhóm còn đủ ứng viên.
        taken_ids = {row["id"] for row in selected}
        leftover = []

        for rows in by_sentiment.values():
            for row in rows:
                if row["id"] not in taken_ids:
                    leftover.append(row)
        selected.extend(leftover[:shortfall])

    selected.sort(key=lambda row: row.get("reactions_count") or 0, reverse=True)

    return selected


async def _channel_authors() -> set[tuple[str, str]]:
    """{(platform, author)} đã đăng về >= CHANNEL_MIN_MOVIES phim khác nhau - trang showbiz/tin phim/studio, không
    phải khán giả. Ngưỡng cao hơn MIN_MOVIES_FOR_REPUTABLE_AUTHOR (2) vì một khán giả thường cũng có thể đăng về
    hai phim."""
    rows = await d1_exec(
        select(author_reputation.c.platform, author_reputation.c.author).where(
            author_reputation.c.distinct_movies >= CHANNEL_MIN_MOVIES
        )
    )
    authors = set()

    for row in rows or []:
        authors.add((row["platform"], row["author"]))

    return authors


# Phim lớn (Trại Buôn Người 26/10: 512 nghìn comment, 10 nghìn bài) không kéo nguyên khối về một lần được - D1 trả
# quá chậm, d1_query hết giờ và trả None, report tưởng phim "0 comment". Mọi câu đọc comment của report đi qua các
# hàm dưới: theo trang / theo nhóm bài, hết giờ lâu hơn, và lỗi thì raise (không lặng lẽ thành 0).
_POST_PAGE = 2000
_POST_BATCH = 80  # D1 cho tối đa 100 tham số một câu
_BATCH_CONCURRENCY = 4
_REPORT_QUERY_TIMEOUT = 120.0
# Mẫu comment cho lời gọi gom topic: rút trước trong SQL khoảng ngần này ứng viên (cố định theo rowid), rồi Python
# lọc trùng / giới hạn mỗi bài / chia theo cảm xúc như cũ để ra REPORT_COMMENT_SAMPLE_SIZE.
REPORT_SAMPLE_CANDIDATES = 40_000


async def _d1_rows(stmt: ClauseElement) -> list[dict[str, Any]]:
    """Chạy câu dựng bằng SQLAlchemy; lỗi D1 thì raise (không lặng lẽ thành 0 - xem docstring _REPORT_QUERY_TIMEOUT)."""
    rows = await d1_exec(stmt, timeout=_REPORT_QUERY_TIMEOUT)

    if rows is None:
        raise RuntimeError("D1 query failed while building the report")

    return rows


async def _comments_of_posts(
    post_ids: list[str], build: Callable[[Any], Select[tuple[Any, ...]]]
) -> list[dict[str, Any]]:
    """Comment (alias c) của các bài đã qua cổng, theo nhóm _POST_BATCH bài, tối đa _BATCH_CONCURRENCY câu song song.

    `build` nhận alias của bảng comments và trả về câu select (đã có điều kiện post_id) để chỗ gọi tự chọn cột.
    """
    semaphore = asyncio.Semaphore(_BATCH_CONCURRENCY)

    async def fetch_batch(batch: list[str]) -> list[dict[str, Any]]:
        """Đọc comment của một nhóm bài (giữ trong giới hạn song song). Trả về list dòng comment."""
        async with semaphore:
            comment_alias = comments_table.alias("c")
            stmt = build(comment_alias).where(comment_alias.c.post_id.in_(batch))
            return await _d1_rows(stmt)

    batches = []

    for start in range(0, len(post_ids), _POST_BATCH):
        batches.append(post_ids[start : start + _POST_BATCH])
    batch_results = await asyncio.gather(*(fetch_batch(batch) for batch in batches))
    all_rows = []

    for batch_rows in batch_results:
        all_rows.extend(batch_rows)

    return all_rows


async def _clamp_comment_stages(movie_id: str, rows: list[dict[str, Any]]) -> None:
    """Kẹp audience_stage 'da_xem' -> 'khac' tại chỗ cho bình luận đăng trước mốc có thể đã xem của phim (chiếu sớm, không
    có thì khởi chiếu - 3 ngày; phim không có ngày nào thì không bình luận nào là đã xem) - nhãn LLM cũ gán da_xem cho
    "phim hay quá" dưới bài về phim chưa chiếu. Cần row["posted_at"]; posted_at trống giữ nguyên.

    Args:
        movie_id: Mã định danh phim.
        rows: Danh sách bản ghi nguồn.
    """
    has_watched = False

    for row in rows:
        if row.get("audience_stage") == "da_xem":
            has_watched = True
            break

    if not has_watched:
        return

    movie_alias = movies.alias("m")
    settings_alias = movie_measure_settings.alias("s")
    found = await d1_exec(
        select(
            func.nullif(settings_alias.c.premiere_date, "").label("premiere_date"),
            movie_alias.c.released_at,
        )
        .select_from(movie_alias.outerjoin(settings_alias, settings_alias.c.movie_id == movie_alias.c.id))
        .where(movie_alias.c.id == movie_id)
    )

    if found:
        movie_row = found[0]
    else:
        movie_row = {}
    start = watched_from(movie_row.get("premiere_date"), movie_row.get("released_at"))

    for row in rows:
        row["audience_stage"] = clamp_stage(row.get("audience_stage") or "", row.get("posted_at"), start) or None


async def _report_posts(movie_id: str) -> dict[str, dict[str, Any]]:
    """Mọi bài của phim qua cổng relevance_label + movie_hashtag_present (xem docstring của
    get_report_sample_for_movie), theo id, mỗi bài có thêm "is_channel": True khi tác giả là một kênh
    (_channel_authors) hoặc đã đăng >= CHANNEL_MIN_POSTS bài về chính phim này (trang chính thức của phim, fanpage)
    - bài của kênh chỉ làm ngữ cảnh, không được coi là ý kiến khán giả.

    Args:
        movie_id: Mã định danh phim.
    """
    movie_rows = await d1_exec(select(movies.c.title).where(movies.c.id == movie_id))
    movie_title = movie_rows[0]["title"] if movie_rows else None
    post_alias = posts_table.alias("p")
    keyword_alias = keywords.alias("k")
    page_query = (
        select(
            post_alias.c.id,
            post_alias.c.url.label("post_url"),
            post_alias.c.content.label("post_content"),
            post_alias.c.author.label("post_author"),
            post_alias.c.platform,
            post_alias.c.like_count.label("post_likes"),
            post_alias.c.reply_count.label("post_comments"),
            (post_alias.c.repost_count + post_alias.c.quote_count + post_alias.c.reshare_count).label("post_shares"),
            keyword_alias.c.keyword.label("post_keyword"),
        )
        .select_from(post_alias.outerjoin(keyword_alias, keyword_alias.c.id == post_alias.c.keyword_id))
        .order_by(post_alias.c.id)
        .limit(_POST_PAGE)
    )
    rows: list[dict[str, Any]] = []
    last = ""

    while True:  # theo trang - phim lớn có hàng chục nghìn bài kèm nội dung
        page = await d1_exec(
            page_query.where(
                post_alias.c.movie_id == movie_id,
                relevant_post(post_alias),
                post_alias.c.id > last,
            ),
            timeout=_REPORT_QUERY_TIMEOUT,
        )

        if page is None:
            raise RuntimeError("D1 query failed while building the report")
        rows += page

        if len(page) < _POST_PAGE:
            break
        last = page[-1]["id"]
    reputable = await reputable_authors()
    posts: dict[str, dict[str, Any]] = {}

    for row in rows:
        is_reputable = (row.get("platform"), row.get("post_author")) in reputable

        if movie_hashtag_present(
            row.get("post_content"), movie_title, row.pop("post_keyword", None), is_reputable_author=is_reputable
        ):
            posts[row["id"]] = row

    channels = await _channel_authors()
    per_author: Counter[tuple[Any, Any]] = Counter()

    for row in posts.values():
        per_author[(row.get("platform"), row.get("post_author"))] += 1

    for row in posts.values():
        key = (row.get("platform"), row.get("post_author"))
        row["is_channel"] = key in channels or per_author[key] >= CHANNEL_MIN_POSTS

    return posts


def _dedupe_candidates(rows: list[dict[str, Any]], posts: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """Comment ứng viên cho mẫu báo cáo: thuộc bài của cổng liên quan, có nhãn cảm xúc thuộc _SENTIMENT_BUCKETS, có nội dung
    thật và không trùng text với comment đứng trước (rows đã xếp nhiều like trước nên giữ bản nhiều like nhất). Mỗi dòng gộp
    thêm các trường của bài (trừ id). Trả về list theo thứ tự rows."""
    seen_texts: set[str] = set()
    candidates: list[dict[str, Any]] = []

    for row in rows:
        post = posts.get(row["post_id"])

        if post is None or row.get("sentiment") not in _SENTIMENT_BUCKETS:
            continue
        message = row.get("message") or ""

        if rule_sentiment(message) is not None:
            continue
        normalized = _normalize_comment_text(message)

        if not normalized or normalized in seen_texts:
            continue
        seen_texts.add(normalized)
        post_fields = {}

        for field_name, field_value in post.items():
            if field_name != "id":
                post_fields[field_name] = field_value
        candidates.append({**row, **post_fields})

    return candidates


def _cap_per_post(candidates: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Giữ tối đa REPORT_COMMENTS_PER_POST comment đầu tiên của mỗi bài (theo thứ tự đã xáo). Trả về list."""
    per_post: Counter[str] = Counter()
    eligible: list[dict[str, Any]] = []

    for row in candidates:
        if per_post[row["post_id"]] >= REPORT_COMMENTS_PER_POST:
            continue
        per_post[row["post_id"]] += 1
        eligible.append(row)

    return eligible


def _pick_comment_sample(eligible: list[dict[str, Any]], comment_limit: int) -> list[dict[str, Any]]:
    """Chọn mẫu comment cuối: giữ chỗ trước cho từng khía cạnh x chiều (tối đa comment_limit // 4 comment), rồi rút phần còn
    lại theo đúng tỉ lệ (cảm xúc x giai đoạn hóng/đã xem). Trả về list xếp theo số tương tác giảm dần."""
    reserved: list[dict[str, Any]] = []
    per_aspect: Counter[str] = Counter()

    for row in eligible:
        tags = _aspect_tags(row.get("aspects"))
        has_room = False

        for tag in tags:
            if per_aspect[tag] < REPORT_ASPECT_RESERVE:
                has_room = True
                break

        if has_room:
            reserved.append(row)
            per_aspect.update(tags)
    reserved = reserved[: comment_limit // 4]

    taken = {row["id"] for row in reserved}
    by_bucket: dict[str, list[dict[str, Any]]] = {}

    for row in eligible:
        if row["id"] not in taken:
            bucket = f"{row['sentiment']}:{row.get('audience_stage') or 'khac'}"
            by_bucket.setdefault(bucket, []).append(row)
    comments = _stratified_sample(by_bucket, comment_limit - len(reserved)) + reserved
    comments.sort(key=lambda row: row.get("reactions_count") or 0, reverse=True)

    return comments


def _sample_rng(movie_id: str) -> random.Random:
    """Ngẫu nhiên nhưng cố định theo phim + ngày: bấm "Tạo report" hai lần trong ngày ra cùng một mẫu.

    Args:
        movie_id: Mã định danh phim.
    """

    return random.Random(f"{movie_id}:{today_vn().isoformat()}")


async def get_report_sample_for_movie(
    movie_id: str,
    *,
    comment_limit: int = REPORT_COMMENT_SAMPLE_SIZE,
    post_limit: int = REPORT_POST_SAMPLE_SIZE,
) -> dict[str, list[dict[str, Any]]]:
    """{"comments": [...], "posts": [...]} cho lời gọi gom topic - KHÔNG dùng cho tỉ lệ cảm xúc tổng thể (xem
    get_movie_sentiment_counts, hàm đếm mọi comment đã phân loại).

    Chỉ lấy bài vừa có relevance_label='related' VỪA qua được movie_hashtag_present (cùng cổng hai tín hiệu với
    danh sách top 100 trong app/repositories/d1/posts/posts.py: riêng relevance_label chỉ là bản sao phán quyết của AI lúc
    ingest - đã xác nhận 2026-09-24 với report "Huyết Thống"), và chỉ comment dưới những bài đó.

    RÚT NGẪU NHIÊN, không lấy top tương tác. Đo trên D1 thật với "Hoàng Hậu Cuối Cùng": 60 bài tương
    tác cao nhất gần như toàn là studio (15 bài của galaxystudiovn) và trang showbiz, và 800 comment top like dồn
    vào 74 bài - mẫu top tương tác đo tiếng nói của các kênh quảng bá, không phải của khán giả. Giờ:
    - comment: bỏ comment không mang nội dung (rule_sentiment - chỉ tag bạn bè/emoji/quá ngắn), comment bị gắn
      not_related và bản trùng text (giữ bản nhiều like nhất), mỗi bài tối đa REPORT_COMMENTS_PER_POST comment, rồi
      rút ngẫu nhiên theo đúng tỉ lệ cảm xúc thật (_stratified_sample);
    - bài: rút ngẫu nhiên trong các bài không phải của kênh (xem _report_posts), rồi thêm các bài chứa comment trong
      mẫu làm ngữ cảnh. Bài có "is_channel" chỉ là ngữ cảnh, prompt cấm dùng làm bằng chứng."""
    posts = await _report_posts(movie_id)
    rng = _sample_rng(movie_id)

    # Rút trước ~REPORT_SAMPLE_CANDIDATES comment trong SQL (băm rowid - cố định, rải đều), không kéo cả trăm nghìn
    # comment về; comment chỉ có emoji/tag (sentiment_source='rule') bỏ luôn trong SQL.
    total = sum((await get_movie_sentiment_counts(movie_id, posts)).values())
    per_mille = min(1000, math.ceil(REPORT_SAMPLE_CANDIDATES * 1000 / max(total, 1)))
    rows = await _comments_of_posts(
        list(posts),
        lambda comment_alias: select(
            comment_alias.c.id,
            comment_alias.c.post_id,
            comment_alias.c.message,
            comment_alias.c.reactions_count,
            comment_alias.c.sentiment,
            comment_alias.c.aspects,
            comment_alias.c.audience_stage,
            comment_alias.c.posted_at,
        ).where(
            _COMMENT_ABOUT_MOVIE_SQL,
            comment_alias.c.sentiment.is_not(None),
            comment_alias.c.message.is_not(None),
            func.coalesce(comment_alias.c.sentiment_source, "") != "rule",
            # Băm rowid: mẫu rút trước trong SQL, cố định và rải đều theo toàn bộ bảng.
            literal_column("abs(c.rowid * 2654435761) % 1000") < per_mille,
        ),
    )
    await _clamp_comment_stages(movie_id, rows)
    rows.sort(key=lambda row: row.get("reactions_count") or 0, reverse=True)  # trùng text: giữ bản nhiều like nhất
    candidates = _dedupe_candidates(rows, posts)
    rng.shuffle(candidates)
    eligible = _cap_per_post(candidates)
    comments = _pick_comment_sample(eligible, comment_limit)

    audience_posts = []

    for post in posts.values():
        if post["is_channel"]:
            continue

        if len((post.get("post_content") or "").strip()) >= MIN_CONTENT_LENGTH:
            audience_posts.append(post)
    audience_posts.sort(key=lambda post: post["id"])  # thứ tự cố định trước khi rút, để seed cho ra cùng mẫu
    sampled = rng.sample(audience_posts, min(post_limit, len(audience_posts)))
    sampled.sort(key=lambda post: post.get("post_likes") or 0, reverse=True)

    return {"comments": comments, "posts": sampled}


# Khía cạnh/nhóm có ít hơn bấy nhiêu comment thì không báo % (quá ít để tin) - cùng ý với min_n của Kompa.
ASPECT_MIN_N = 10
# Xu hướng: so % khen của ASPECT_TREND_DAYS ngày gần nhất (tính tới comment mới nhất của phim, không phải hôm nay -
# crawl có độ trễ) với ASPECT_TREND_DAYS ngày trước đó; tụt >= ASPECT_SLIP_POINTS điểm thì gắn "đang tụt".
ASPECT_TREND_DAYS = 7
ASPECT_SLIP_POINTS = 10
ASPECT_QUOTES_PER_SIDE = 2
_QUOTE_MIN_CHARS = 15


def _positive_pct(positive_count: int, negative_count: int) -> int | None:
    """% khen trong số lượt khen + chê; None khi tổng chưa tới ASPECT_MIN_N (quá ít để tin). Trả về số nguyên hoặc None.

    Args:
        positive_count: Số lượng của `positive`.
        negative_count: Số lượng của `negative`.
    """
    total = positive_count + negative_count

    if total < ASPECT_MIN_N:
        return None

    return round(positive_count * 100 / total)


def _count_between(rows: list[dict[str, Any]], start: str, stop: str | None) -> int:
    """Đếm dòng có posted_at trong [start, stop) (stop=None là không chặn trên). Trả về số dòng."""
    count = 0

    for row in rows:
        posted_at = row.get("posted_at")

        if not posted_at:
            continue

        if posted_at < start:
            continue

        if stop is not None and posted_at >= stop:
            continue
        count += 1

    return count


def _pick_quotes(rows: list[dict[str, Any]], posts: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """Các dòng tới theo thứ tự like giảm dần; mỗi bài tối đa một câu để không trích cùng một cuộc thảo luận."""
    picked: list[dict[str, Any]] = []
    seen_posts: set[str] = set()

    for row in rows:
        message = " ".join((row.get("message") or "").split())

        if len(message) < _QUOTE_MIN_CHARS or row["post_id"] in seen_posts:
            continue
        seen_posts.add(row["post_id"])
        post = posts[row["post_id"]]
        picked.append(
            {
                "source": "comment",
                "id": row["id"],
                "text": message,
                "likes": row.get("reactions_count") or 0,
                # Không kèm tên / link / ảnh người bình luận: trích dẫn hiện cho khách hàng (chính sách nền tảng).
                "post_url": post.get("post_url"),
                "post_content": post.get("post_content"),
                "post_author": post.get("post_author"),
                "platform": post.get("platform"),
            }
        )

        if len(picked) >= ASPECT_QUOTES_PER_SIDE:
            break

    return picked


def _tag_comments(rows: list[dict[str, Any]], posts: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """Giữ comment thuộc các bài của cổng liên quan và có nội dung thật (bỏ comment chỉ tag/emoji), gắn thêm
    row["aspect_tags"] là các tag khía cạnh hợp lệ trong ASPECTS. Trả về list dòng đã gắn tag, giữ thứ tự đầu vào."""
    tagged: list[dict[str, Any]] = []

    for row in rows:
        if row["post_id"] not in posts or rule_sentiment(row.get("message") or "") is not None:
            continue
        aspects = loads_or_none(row.get("aspects") or "[]", source="report_data.aspects")

        if not isinstance(aspects, list):
            aspects = []
        aspect_tags = []

        for aspect in aspects:
            if isinstance(aspect, str) and aspect.rsplit(":", 1)[0] in ASPECTS:
                aspect_tags.append(aspect)
        row["aspect_tags"] = aspect_tags
        tagged.append(row)

    return tagged


def _trend_windows(tagged: list[dict[str, Any]]) -> tuple[str, str] | None:
    """Hai mốc cắt cho xu hướng, tính lùi từ comment mới nhất (không phải hôm nay - crawl có độ trễ): (2 x
    ASPECT_TREND_DAYS ngày trước, ASPECT_TREND_DAYS ngày trước). Trả về None khi không comment nào có posted_at."""
    posted_times = []

    for row in tagged:
        if row.get("posted_at"):
            posted_times.append(row["posted_at"])
    latest = max(posted_times, default=None)

    if not latest:
        return None
    end = datetime.fromisoformat(latest)

    return (
        (end - timedelta(days=2 * ASPECT_TREND_DAYS)).isoformat(),
        (end - timedelta(days=ASPECT_TREND_DAYS)).isoformat(),
    )


def _aspect_trend(
    positive_rows: list[dict[str, Any]], negative_rows: list[dict[str, Any]], windows: tuple[str, str] | None
) -> dict[str, int] | None:
    """% khen của một khía cạnh ở cửa sổ trước và cửa sổ gần nhất. Trả về {"from", "to"}, hoặc None khi không có mốc hoặc
    một cửa sổ chưa đủ ASPECT_MIN_N lượt."""

    if not windows:
        return None
    prev_from, recent_from = windows
    before = _positive_pct(
        _count_between(positive_rows, prev_from, recent_from),
        _count_between(negative_rows, prev_from, recent_from),
    )
    after = _positive_pct(
        _count_between(positive_rows, recent_from, None),
        _count_between(negative_rows, recent_from, None),
    )

    if before is None or after is None:
        return None

    return {"from": before, "to": after}


def _stage_stats(tagged: list[dict[str, Any]]) -> tuple[dict[str, int], dict[str, int] | None]:
    """Đếm comment theo giai đoạn khán giả và so % khen của nhóm đang hóng với nhóm đã xem. Trả về (số comment theo từng
    giai đoạn trong STAGES, expectation {hong_positive, da_xem_positive, gap} hoặc None khi một nhóm chưa đủ mẫu)."""
    stage_counts: Counter[str] = Counter()

    for row in tagged:
        stage_counts[row.get("audience_stage") or "khac"] += 1

    by_stage = {}

    for stage in ("hong", "da_xem"):
        positive_count = 0
        negative_count = 0

        for row in tagged:
            if row.get("audience_stage") != stage:
                continue
            if row["sentiment"] == "positive":
                positive_count += 1
            if row["sentiment"] == "negative":
                negative_count += 1
        by_stage[stage] = _positive_pct(positive_count, negative_count)

    expectation = None

    if by_stage["hong"] is not None and by_stage["da_xem"] is not None:
        expectation = {
            "hong_positive": by_stage["hong"],
            "da_xem_positive": by_stage["da_xem"],
            "gap": by_stage["da_xem"] - by_stage["hong"],
        }

    counts_by_stage = {}

    for stage in STAGES:
        counts_by_stage[stage] = stage_counts.get(stage, 0)

    return counts_by_stage, expectation


async def get_movie_aspect_stats(movie_id: str) -> dict[str, Any]:
    """Số liệu khía cạnh + giai đoạn khán giả của phim, đếm thẳng trên MỌI comment đã được gán khía cạnh (không
    phải mẫu) dưới các bài qua cổng liên quan (_report_posts) - xem app/ai/domain/aspects.py. Bỏ comment không mang nội
    dung (rule_sentiment) khỏi mẫu số để "tỉ trọng nhắc tới" không bị loãng bởi comment chỉ tag bạn bè.

    - aspects: mỗi khía cạnh có mentions, mention_share (% comment có nhắc), positive/negative (% khen/chê trong
      số lượt nhắc, None khi < ASPECT_MIN_N), trend {from, to} của % khen theo cửa sổ ASPECT_TREND_DAYS ngày và
      slipping khi tụt >= ASPECT_SLIP_POINTS điểm.
    - stage: số comment đang hóng / đã xem / khác.
    - expectation: % khen (positive / (positive + negative)) của nhóm đang hóng so với nhóm đã xem.
    - quotes: tối đa ASPECT_QUOTES_PER_SIDE câu khen và chê nhiều like nhất mỗi khía cạnh, mỗi bài một câu.

    Args:
        movie_id: Mã định danh phim.
    """
    posts = await _report_posts(movie_id)
    rows = await _comments_of_posts(
        list(posts),
        lambda comment_alias: select(
            comment_alias.c.id,
            comment_alias.c.post_id,
            comment_alias.c.message,
            comment_alias.c.reactions_count,
            comment_alias.c.sentiment,
            comment_alias.c.aspects,
            comment_alias.c.audience_stage,
            comment_alias.c.posted_at,
        ).where(
            _COMMENT_ABOUT_MOVIE_SQL,
            comment_alias.c.insights_classified_at.is_not(None),
            comment_alias.c.message.is_not(None),
        ),
    )
    await _clamp_comment_stages(movie_id, rows)
    rows.sort(key=lambda row: row.get("reactions_count") or 0, reverse=True)  # trích dẫn: nhiều like trước
    tagged = _tag_comments(rows, posts)
    total = len(tagged)
    windows = _trend_windows(tagged)

    aspects_out: list[dict[str, Any]] = []
    quotes: dict[str, dict[str, list[dict[str, Any]]]] = {}

    for key, (label, _desc) in ASPECTS.items():
        if key in DISCUSSION_ONLY_ASPECTS:
            continue
        positive_rows = []
        negative_rows = []

        for row in tagged:
            if f"{key}:+" in row["aspect_tags"]:
                positive_rows.append(row)
            if f"{key}:-" in row["aspect_tags"]:
                negative_rows.append(row)
        mentions = len(positive_rows) + len(negative_rows)

        if not mentions:
            continue
        trend = _aspect_trend(positive_rows, negative_rows, windows)
        positive = _positive_pct(len(positive_rows), len(negative_rows))

        if total:
            mention_share = round(mentions * 100 / total, 1)
        else:
            mention_share = 0.0

        if positive is None:
            negative = None
        else:
            negative = 100 - positive
        slipping = bool(trend and trend["from"] - trend["to"] >= ASPECT_SLIP_POINTS)
        aspects_out.append(
            {
                "aspect": key,
                "label": label,
                "mentions": mentions,
                "mention_share": mention_share,
                "positive": positive,
                "negative": negative,
                "trend": trend,
                "slipping": slipping,
            }
        )
        quotes[key] = {"khen": _pick_quotes(positive_rows, posts), "che": _pick_quotes(negative_rows, posts)}
    aspects_out.sort(key=lambda aspect_row: aspect_row["mentions"], reverse=True)

    stage_counts_by_stage, expectation = _stage_stats(tagged)

    return {
        "comments": total,
        "min_n": ASPECT_MIN_N,
        "trend_days": ASPECT_TREND_DAYS,
        "aspects": aspects_out,
        "stage": stage_counts_by_stage,
        "expectation": expectation,
        "quotes": quotes,
    }


async def get_movie_sentiment_counts(movie_id: str, posts: dict[str, dict[str, Any]] | None = None) -> dict[str, int]:
    """Số lượng mọi comment đã phân loại của phim này, nhóm theo nhãn cảm xúc - sự thật gốc
    cho tỉ lệ overall_sentiment của report (chỗ gọi tính bằng phép chia đơn giản, không
    để LLM ước lượng), trên TOÀN BỘ tập comment, không chỉ mẫu có giới hạn đưa vào lời
    gọi gom topic.

    Cùng cổng relevance_label='related' VÀ movie_hashtag_present như
    get_report_sample_for_movie ở trên, cùng lý do - tỉ lệ phải lấy từ đúng tập comment
    đúng chủ đề mà mẫu được rút ra, không phải từ một tập lớn hơn vẫn chứa comment của
    bài lạc đề. Riêng relevance_label không phải bằng chứng củng cố độc lập (xem
    docstring của hàm kia); hàm này từng bỏ qua cổng thứ hai, và đó chính là lý do "Huyết
    Thống" (một tên phim là từ vựng thông thường) vẫn làm bẩn tỉ lệ cảm xúc của chính nó
    ngay cả sau khi danh sách bài và mẫu comment đã được sửa để lọc bỏ - phần đếm ở đây
    chạy thẳng trên nhãn thô, không kiểm tra lại. Lấy mọi comment đã phân loại (không chỉ
    một mẫu có giới hạn, khác với get_report_sample_for_movie) vì cần đếm đúng toàn bộ,
    không phải mẫu đại diện - sau đó movie_hashtag_present vẫn chạy bằng Python trên từng
    dòng."""
    # Đếm trong SQL theo (bài, nhãn) - vài chục nghìn dòng nhỏ thay vì từng comment kèm nội dung bài (512 nghìn dòng
    # với Trại Buôn Người, 26/10) - rồi chỉ cộng các bài qua cổng của _report_posts (cùng movie_hashtag_present).
    if posts is None:
        posts = await _report_posts(movie_id)
    comment_alias = comments_table.alias("c")
    post_alias = posts_table.alias("p")
    rows = await _d1_rows(
        select(comment_alias.c.post_id, comment_alias.c.sentiment, func.count().label("n"))
        .select_from(comment_alias.join(post_alias, post_alias.c.id == comment_alias.c.post_id))
        .where(
            post_alias.c.movie_id == movie_id,
            relevant_post(post_alias),
            _COMMENT_ABOUT_MOVIE_SQL,
            comment_alias.c.sentiment.is_not(None),
        )
        .group_by(comment_alias.c.post_id, comment_alias.c.sentiment)
    )
    counts: dict[str, int] = {}

    for row in rows:
        if row["post_id"] in posts:
            counts[row["sentiment"]] = counts.get(row["sentiment"], 0) + int(row["n"])

    return counts


async def upsert_social_topic_report(
    *, movie_id: str, dashboard_data_json: str, comment_count: int, post_count: int, kira_model: str | None
) -> bool:
    """Upsert theo movie_id vào social_topic_reports - mỗi phim một dòng, bị ghi đè mỗi lần
    scripts/jobs/social_topic_reports.py chạy (không giữ lịch sử; không có gì đọc
    report cũ)."""

    if not _configured():
        return False

    generated_at = datetime.now(tz=UTC).isoformat()
    report = social_topic_reports.c
    fields = {
        "dashboard_data_json": dashboard_data_json,
        "comment_count": comment_count,
        "post_count": post_count,
        "kira_model": kira_model,
        "generated_at": generated_at,
    }
    existing_rows = await d1_exec(select(report.id).where(report.movie_id == movie_id))

    if existing_rows:
        stmt = update(social_topic_reports).where(report.id == existing_rows[0]["id"]).values(**fields)
    else:
        stmt = insert(social_topic_reports).values(id=f"str_{uuid.uuid4()}", movie_id=movie_id, **fields)

    return await d1_exec(stmt) is not None

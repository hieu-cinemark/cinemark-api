"""Review Angles: đọc dần bài đăng từ Premiere và gom thành các góc nhìn về phim.

Mỗi lô 24 bài của một phim; AI gom vào góc đã có hoặc tạo góc mới. Phim ưu tiên (Redis `REVIEW_FOCUS_KEY`) đọc liên tục;
còn lại xoay vòng các phim đã qua Premiere trong 60 ngày, mỗi lượt đọc liên tiếp tới TICK_SECONDS, tối đa
settings.review_angles_daily_batches lô/ngày.

Thứ tự đọc (16/11/2026 - trước đó một con trỏ đi từ Premiere tới nay; bài mới về nhanh hơn tốc độ đọc nên sau 3 tuần
Chị Chị Em Em 3 mới đọc tới 2 ngày sau Premiere). Theo `posted_at`, state giữ ba mốc:
  - `head`: bài đăng từ đây trở đi là bài mới - đọc TRƯỚC, tăng dần; mỗi giờ quét lại 48 giờ dưới `head` (bài về muộn);
  - `cursor` .. `tail`: khoảng chưa đọc (cursor là con trỏ cũ) - đọc lùi từ `tail` về `cursor` khi hết bài mới, để các
    tuần gần đây có trước. `tail` <= `cursor` là đã đọc hết. Trang hiện khoảng này (Worker filmReviewAngles.ts).

YouTube (16/11/2026): đọc tiêu đề + mô tả + đoạn đầu transcript (bảng post_transcripts).

Kết quả ghi R2 `analysis/review-angles/v2/<movieId>/state.json` và `page-N.json` (khoá camelCase vì Worker đọc trực
tiếp).
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from datetime import UTC, date, datetime, timedelta
from typing import Any
from urllib.parse import urlencode

from botocore.exceptions import ClientError
from sqlalchemy import func, literal_column, select

from app.ai.domain.aspects import REVIEW_ASPECTS
from app.ai.prompts.posts.review_angles import REVIEW_ANGLES_SYSTEM
from app.ai.runtime import call_llm_json
from app.ai.tasks.posts.review_angles import angle_id_of, has_text, js_json, parse_batch
from app.clients.databases import lake
from app.clients.databases.redis import REDIS_KEY_PREFIX, get_redis_client
from app.core.config import settings
from app.core.constants import ALL_PLATFORMS as PLATFORMS
from app.core.locks import acquire_redis_lock, release_redis_lock
from app.core.logging import get_logger
from app.core.time import DAY_SECONDS, vn_day, vn_midnight_utc
from app.domain.channels import channel_of_post, channel_url
from app.repositories.d1.posts.post_filters import relevant_post
from app.repositories.d1.posts.transcripts import load_texts as load_transcripts
from app.repositories.d1.sql import d1_exec, json_values
from app.repositories.d1.tables import movie_measure_settings, movies
from app.repositories.d1.tables import posts as posts_table

logger = get_logger(__name__)

BATCH_SIZE = 24
CAPTION_CHARS = 4000
NEW_SCAN_LIMIT = 200
LATE_WINDOW = timedelta(hours=48)
LATE_SCAN_EVERY_MS = 3_600_000
LATE_SCAN_LIMIT = 5000
# Lần đầu chạy bản ba mốc: bài trong chừng này giờ gần nhất tính là bài mới, phần trước đó là khoảng đọc lùi.
NEW_WINDOW = timedelta(hours=24)
ACTIVE_DAYS = 60
# YouTube: caption gửi AI = tiêu đề + mô tả (cắt) + đoạn đầu transcript.
YOUTUBE_TEXT_CHARS = 1500
TRANSCRIPT_CHARS = 2500
MAX_BATCH_FAILURES = 3
# Góc nhìn tối đa mỗi khía cạnh (prompt nói 8, ở đây chừa dư): quá số này thì bài được gán vào góc gần nhất thay vì thêm góc mới -
# chặn việc danh sách góc phình ra từng lô và vụn thành hàng chục góc gần nghĩa.
MAX_ANGLES_PER_ASPECT = 10
FOCUS_TICK_SECONDS = 4 * 60
# Lượt thường (scheduler/ai_jobs.py gọi mỗi ~200 giây, không chồng lượt): đọc liên tiếp tới chừng này giây.
TICK_SECONDS = 170

_PREFIX = f"{REDIS_KEY_PREFIX}review_angles:"
REVIEW_FOCUS_KEY = f"{_PREFIX}focus"

# hàm thuần


def premiere_start(day: str) -> str:
    """Đầu ngày VN theo UTC, dạng posted_at đã lưu (giây, +00:00)."""

    return vn_midnight_utc(date.fromisoformat(day)).isoformat(timespec="seconds")


def _valid_day(value: Any) -> str | None:
    """Lấy 10 ký tự đầu của value làm ngày YYYY-MM-DD hợp lệ. Trả về chuỗi ngày hoặc None nếu sai định dạng."""
    day = str(value or "")[:10]

    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
        return None

    try:
        return date.fromisoformat(day).isoformat()
    except ValueError:
        return None


# lưu trữ


def angles_dir(movie_id: str) -> str:
    """Thư mục R2 chứa state và các trang bài của một phim. Trả về đường dẫn dạng chuỗi.

    Args:
        movie_id: Mã định danh phim.
    """

    return f"analysis/review-angles/v2/{movie_id}"


async def read_json(key: str) -> Any:
    """Đọc file JSON từ R2. Trả về None nếu file chưa có; lỗi khác thì raise."""

    try:
        return json.loads(await lake.get_object(key))
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
            return None
        raise


async def write_json(key: str, value: Any) -> None:
    """Ghi value thành file JSON lên R2. Không trả gì."""
    await lake.put_object(key, json.dumps(value, ensure_ascii=False).encode(), "application/json")


def empty_state() -> dict[str, Any]:
    """State rỗng (version 2) cho một phim chưa đọc lô nào. Trả về dict mới."""

    return {
        "version": 2,
        "cursor": None,
        "head": None,
        "tail": None,
        "tailIds": [],
        "recent": {},
        "lateScanAt": 0,
        "pages": 0,
        "analyzed": {},
        "sources": {},
        "updatedAt": None,
        "model": None,
        "angles": [],
    }


_movies: dict[str, tuple[float, dict[str, Any] | None]] = {}
_MOVIE = movies.alias("m")
_SETTINGS = movie_measure_settings.alias("s")
_POST = posts_table.alias("p")
_MOVIE_DATES = _MOVIE.outerjoin(_SETTINGS, _SETTINGS.c.movie_id == _MOVIE.c.id)
# Bài của phim trên các nền tảng Review Angles đọc, theo thời gian đăng.
_SCAN_BASE = select(_POST.c.id, _POST.c.platform, _POST.c.posted_at).where(
    _POST.c.platform.in_(PLATFORMS), relevant_post(_POST)
)
_SCAN = _SCAN_BASE.order_by(_POST.c.posted_at, _POST.c.id)
_SCAN_DESC = _SCAN_BASE.order_by(_POST.c.posted_at.desc(), _POST.c.id.desc())


async def load_movie(movie_id: str) -> dict[str, Any] | None:
    """Đọc tên phim và ngày Premiere (hoặc ngày khởi chiếu) từ D1, cache 1 giờ. Trả về {"title", "premiereDate"} hoặc None
    (D1 lỗi thì trả bản cache cũ nếu có).

    Args:
        movie_id: Mã định danh phim.
    """
    cached = _movies.get(movie_id)

    if cached and time.monotonic() - cached[0] < 3600:
        return cached[1]
    rows = await d1_exec(
        select(_MOVIE.c.title, _MOVIE.c.released_at, _SETTINGS.c.premiere_date)
        .select_from(_MOVIE_DATES)
        .where(_MOVIE.c.id == movie_id)
        .limit(1)
    )

    if rows is None:
        if cached:
            return cached[1]

        return None
    movie = None

    if rows:
        premiere = _valid_day(rows[0].get("premiere_date"))
        release = _valid_day(rows[0].get("released_at"))
        movie = {"title": rows[0]["title"], "premiereDate": premiere or release}
    _movies[movie_id] = (time.monotonic(), movie)

    return movie


def _available(movie: dict[str, Any] | None) -> bool:
    """Phim đã tới ngày Premiere chưa. Trả về True khi có ngày Premiere và không muộn hơn hôm nay (giờ VN)."""

    if not movie:
        return False

    if not movie["premiereDate"]:
        return False

    return movie["premiereDate"] <= vn_day()


# một lô


def _iso_utc(moment: datetime) -> str:
    """Đổi thời điểm sang chuỗi ISO UTC chính xác tới giây (cùng dạng posted_at đã lưu). Trả về chuỗi."""

    return moment.astimezone(UTC).isoformat(timespec="seconds")


def init_marks(state: dict[str, Any], start: str, now: datetime | None = None) -> None:
    """Đặt head/tail/cursor cho state chưa có (state mới, hoặc state của bản một con trỏ trước 16/11/2026)."""

    if state.get("head"):
        return
    # cursor = cận dưới (không tính) của khoảng chưa đọc; state mới thì lùi 1 giây để bài đúng giờ Premiere vẫn được đọc.
    cursor = state.get("cursor") or _iso_utc(datetime.fromisoformat(start) - timedelta(seconds=1))
    head = max(cursor, start, _iso_utc((now or datetime.now(tz=UTC)) - NEW_WINDOW))
    state.update(cursor=cursor, head=head, tail=head, tailIds=[])


async def _next_batch(movie_id: str, start: str, state: dict[str, Any]) -> tuple[list[dict[str, Any]], str]:
    """(bài của lô, "new" | "gap"): bài mới từ head trước, rồi bài về muộn, rồi đọc lùi khoảng cursor..tail."""
    init_marks(state, start)
    head, tail, cursor = state["head"], state["tail"], state["cursor"]
    recent, tail_ids = state["recent"], set(state.get("tailIds") or [])
    fresh = await d1_exec(_SCAN.where(_POST.c.movie_id == movie_id, _POST.c.posted_at >= head).limit(NEW_SCAN_LIMIT))

    if fresh is None:
        raise RuntimeError("Không đọc được bảng posts")
    pending = []

    for post in fresh:
        if post["id"] not in recent:
            pending.append(post)

    if pending:
        return pending[:BATCH_SIZE], "new"

    if time.time() * 1000 - state.get("lateScanAt", 0) > LATE_SCAN_EVERY_MS:
        state["lateScanAt"] = int(time.time() * 1000)
        # Dưới tail là phần đọc lùi lo; từ tail tới head đã đọc - bài nào chưa có là bài về muộn.
        late_from = max(tail, start, _iso_utc(datetime.fromisoformat(head) - LATE_WINDOW))
        late = await d1_exec(
            _SCAN.where(_POST.c.movie_id == movie_id, _POST.c.posted_at >= late_from, _POST.c.posted_at < head).limit(
                LATE_SCAN_LIMIT
            ),
            timeout=60.0,
        )
        pending = []

        for post in late or []:
            if post["id"] not in recent and post["id"] not in tail_ids:
                pending.append(post)

        if pending:
            return pending[:BATCH_SIZE], "new"

    if tail <= cursor:
        return [], "new"
    gap = await d1_exec(
        _SCAN_DESC.where(_POST.c.movie_id == movie_id, _POST.c.posted_at > cursor, _POST.c.posted_at <= tail).limit(
            NEW_SCAN_LIMIT
        )
    )

    if gap is None:
        raise RuntimeError("Không đọc được bảng posts")
    pending = []

    for post in gap:
        if post["id"] not in tail_ids and post["id"] not in recent:
            pending.append(post)

    if not pending:
        state.update(tail=cursor, tailIds=[])  # đã đọc hết khoảng thiếu

    return pending[:BATCH_SIZE], "gap"


def mark_read(state: dict[str, Any], metas: list[dict[str, Any]], kind: str) -> None:
    """Dời mốc sau một lô: bài mới đẩy head lên; lô đọc lùi kéo tail xuống (nhớ id các bài đúng giờ tail để không đọc lại)."""

    if kind == "gap":
        low = min(meta["posted_at"] for meta in metas)
        same = []

        for meta in metas:
            if meta["posted_at"] == low:
                same.append(meta["id"])

        if low == state["tail"]:
            state["tailIds"] = (state.get("tailIds") or []) + same
        else:
            state["tailIds"] = same
        state["tail"] = low
    else:
        for meta in metas:
            state["recent"][meta["id"]] = meta["posted_at"]
            state["head"] = max(state["head"], meta["posted_at"])
    keep_after = _iso_utc(datetime.fromisoformat(state["head"]) - LATE_WINDOW - timedelta(hours=1))
    kept_recent = {}

    for post_id, posted_at in state["recent"].items():
        if not posted_at or posted_at >= keep_after:
            kept_recent[post_id] = posted_at
    state["recent"] = kept_recent


def _words(text: str) -> set[str]:
    """Tách text thành tập từ chữ thường dài hơn 1 ký tự. Trả về set các từ.

    Args:
        text: Văn bản đầu vào.
    """
    words = set()

    for word in re.findall(r"\w+", text.lower()):
        if len(word) > 1:
            words.add(word)

    return words


def nearest_angle(angles: list[dict[str, Any]], aspect: str, name: str) -> dict[str, Any] | None:
    """Góc cùng khía cạnh gần tên nhất (trùng nhiều từ nhất, hoà thì góc đã có nhiều bài nhất)."""
    same = []

    for angle in angles:
        if angle["aspect"] == aspect:
            same.append(angle)

    if not same:
        return None
    target = _words(name)

    def closeness(angle: dict[str, Any]) -> tuple[float, int]:
        """Điểm giống tên (tỉ lệ từ trùng) rồi tới số bài đã có của góc. Trả về tuple dùng để so sánh."""
        angle_words = _words(angle["name"])
        overlap = len(target & angle_words) / max(1, len(target | angle_words))

        return overlap, len(angle["refs"])

    return max(same, key=closeness)


def _num(value: Any) -> int:
    """Đổi value thành số nguyên không âm; không đổi được thì 0. Trả về int."""

    try:
        return max(0, int(value or 0))
    except TypeError, ValueError:
        return 0


def youtube_caption(content: str, transcript: str | None) -> str:
    """Video YouTube: tiêu đề + mô tả (cắt) + đoạn đầu transcript - phần người nói mới là nội dung review."""
    text = content[:YOUTUBE_TEXT_CHARS].strip()

    if transcript:
        text = f"{text}\n\nPhụ đề/lời thoại (transcript): {transcript[:TRANSCRIPT_CHARS].strip()}"

    return text


async def _transcripts(external_ids: list[str]) -> dict[str, str]:
    """{external_id: transcript} của video YouTube (post_transcripts). Lỗi / chưa có bảng thì rỗng - vẫn đọc tiêu đề.

    Args:
        external_ids: Danh sách mã định danh của `external`.
    """

    return await load_transcripts("youtube", external_ids, TRANSCRIPT_CHARS)


async def _load_posts(movie_id: str, ids: list[str]) -> list[dict[str, Any]]:
    """Đọc nội dung các bài (theo id) của phim từ D1, kèm transcript YouTube, dựng thành dòng bài cho trang Review Angles.
    Trả về list bài xếp theo postedAt; D1 lỗi thì raise."""

    if not ids:
        return []
    post_alias = posts_table.alias("p")
    # Danh sách id qua MỘT tham số JSON (giới hạn 100 tham số của D1), dạng `id IN (SELECT value FROM json_each(?))` để SQLite
    # tra theo khoá chính. 14/11/2026: trước đó là JOIN json_each ... WHERE movie_id = ? - planner duyệt mọi bài của phim cho
    # từng id, 114 triệu dòng đọc/ngày (truy vấn nặng nhất D1).
    rows = await d1_exec(
        select(
            post_alias.c.id,
            post_alias.c.external_id,
            post_alias.c.platform,
            post_alias.c.author,
            post_alias.c.url,
            post_alias.c.posted_at,
            # Cắt nội dung ngay trong SQL để không kéo cả caption dài về Python.
            literal_column(f"substr({post_alias.name}.content, 1, {CAPTION_CHARS + 1})").label("content"),
            post_alias.c.like_count,
            post_alias.c.reply_count,
            post_alias.c.repost_count,
            post_alias.c.reshare_count,
            post_alias.c.quote_count,
            post_alias.c.view_count,
        )
        # "+" tắt index movie_id cho điều kiện này: SQLite tra từng id theo khoá chính rồi mới lọc phim (đo EXPLAIN 14/11/2026).
        .where(post_alias.c.id.in_(json_values(ids)), literal_column(f"+{post_alias.name}.movie_id") == movie_id)
    )

    if rows is None:
        raise RuntimeError("Không đọc được bảng posts")
    youtube_ids = []

    for row in rows:
        if row["platform"] == "youtube":
            youtube_ids.append(row["external_id"])
    transcripts = await _transcripts(youtube_ids)
    result = []

    for row in rows:
        channel = channel_of_post(row)
        likes, comments = _num(row.get("like_count")), _num(row.get("reply_count"))
        shares = _num(row.get("repost_count")) + _num(row.get("reshare_count")) + _num(row.get("quote_count"))
        content = row.get("content") or ""

        if row["platform"] == "youtube":
            content = youtube_caption(content, transcripts.get(row["external_id"]))
        views = _num(row.get("view_count"))

        if channel:
            source_key = f"{row['platform']}|{channel['handle']}"
            source_url = channel_url(row["platform"], channel["kind"], channel["handle"])
        else:
            source_key = ""
            source_url = row.get("url") or ""

        if row["platform"] == "tiktok" or views > 0:
            shown_views = views
        else:
            shown_views = None
        result.append(
            {
                "id": row["id"],
                "platform": row["platform"],
                "source": {
                    "key": source_key,
                    "name": (row.get("author") or "").strip() or "Chưa rõ tác giả",
                    "url": source_url,
                },
                "url": row.get("url") or "",
                "postedAt": row.get("posted_at"),
                "caption": content[:CAPTION_CHARS],
                "captionTruncated": len(content) > CAPTION_CHARS,
                "imageUrl": "/api/social-topic/review-angles/image?"
                + urlencode({"movieId": movie_id, "postId": row["id"]}),
                "presentation": {"priority": 0, "label": None, "signals": []},
                "likes": likes,
                "comments": comments,
                "shares": shares,
                "views": shown_views,
                "interactions": likes + comments + shares,
            }
        )

    return sorted(result, key=lambda post: post.get("postedAt") or "")


def _angles_catalog(state: dict[str, Any]) -> list[dict[str, Any]]:
    """Danh mục góc nhìn đã có gửi kèm cho model: mô tả cắt ngắn và số bài, để model biết góc đã nói về ý gì mà tái sử
    dụng, thay vì chỉ thấy tên. Trả về list dict."""
    catalog = []

    for angle in state["angles"]:
        catalog.append(
            {
                "id": angle["id"],
                "name": angle["name"],
                "aspect": angle["aspect"],
                "description": (angle.get("description") or "")[:120],
                "posts": len(angle["refs"]),
            }
        )

    return catalog


def _batch_cache_key(movie_id: str, catalog: list[dict[str, Any]], readable: list[dict[str, Any]]) -> str:
    """Khoá cache Redis của một lô theo nội dung (phim, danh mục góc, caption từng bài). Trả về chuỗi khoá."""
    cache_posts = []

    for post in readable:
        cache_posts.append({"id": post["id"], "caption": post["caption"]})
    payload = js_json({"movieId": movie_id, "catalog": catalog, "posts": cache_posts})

    return f"{_PREFIX}batch:" + hashlib.sha256(payload.encode()).hexdigest()


def _batch_user_prompt(movie: dict[str, Any], catalog: list[dict[str, Any]], readable: list[dict[str, Any]]) -> str:
    """Dựng prompt người dùng (JSON) gửi model: phim, khía cạnh, góc đã có và các bài của lô. Trả về chuỗi JSON."""
    prompt_posts = []

    for post in readable:
        if post["captionTruncated"]:
            coverage = "Caption chỉ có phần đầu đã lưu cho phân tích."
        else:
            coverage = "Caption đã lưu."
        prompt_posts.append(
            {
                "id": post["id"],
                "platform": post["platform"],
                "source": post["source"]["name"],
                "caption": post["caption"],
                "coverage": coverage,
            }
        )

    return json.dumps(
        {
            "movieTitle": movie["title"],
            "premiereDate": movie["premiereDate"],
            "aspects": REVIEW_ASPECTS,
            "existingAngles": catalog,
            "posts": prompt_posts,
        },
        ensure_ascii=False,
    )


async def _ask_angles(
    movie_id: str,
    movie: dict[str, Any],
    readable: list[dict[str, Any]],
    first_meta_id: str,
    state: dict[str, Any],
    redis: Any,
) -> tuple[dict[str, Any], bool, int, bool]:
    """Lấy câu trả lời gom góc nhìn cho các bài đọc được: trúng cache Redis thì dùng luôn, không thì hỏi AI (rồi cache).
    Trả về (answer, ai_called, tokens, retry). retry=True khi AI trả về không đọc được và chưa quá MAX_BATCH_FAILURES
    lần (state["failures"] đã cập nhật, chỗ gọi lưu state rồi dừng lô)."""
    answer: dict[str, Any] = {"summary": "", "angles": []}
    catalog = _angles_catalog(state)
    cache_key = _batch_cache_key(movie_id, catalog, readable)

    cached = await redis.get(cache_key)
    parsed = None

    if cached:
        parsed = parse_batch(json.loads(cached), readable, state["angles"])

    if parsed:
        return parsed, False, 0, False

    user_prompt = _batch_user_prompt(movie, catalog, readable)
    raw, content = await call_llm_json(
        system_prompt=REVIEW_ANGLES_SYSTEM,
        user_prompt=user_prompt,
        max_tokens=8000,
        task="review_angles",
        temperature=0.2,
    )
    # Bee không trả số token từng lượt - ước lượng ~3 ký tự/token (tiếng Việt).
    tokens = round((len(REVIEW_ANGLES_SYSTEM) + len(user_prompt) + len(content)) / 3)
    parsed = parse_batch(raw, readable, state["angles"])

    if parsed:
        await redis.set(cache_key, json.dumps(parsed, ensure_ascii=False), ex=30 * DAY_SECONDS)
        state["model"] = "bee"

        return parsed, True, tokens, False

    count = (state.get("failures") or {}).get(first_meta_id, 0) + 1
    state["failures"] = {first_meta_id: count}

    if count < MAX_BATCH_FAILURES:
        return answer, True, tokens, True
    logger.warning("review_angles_batch_skipped", movie_id=movie_id, first_post=first_meta_id)

    return answer, True, tokens, False


def _add_angles_to_state(
    state: dict[str, Any], answer: dict[str, Any], readable: list[dict[str, Any]], page: int
) -> None:
    """Đưa các góc nhìn model trả về vào state: dùng góc đã có (theo id), hoặc góc gần nhất khi khía cạnh đã đủ
    MAX_ANGLES_PER_ASPECT, hoặc tạo góc mới; thêm bằng chứng (bài + trích dẫn) chưa có vào refs của góc. Không trả gì."""
    posts_by_id = {}

    for post in readable:
        posts_by_id[post["id"]] = post

    for item in answer["angles"]:
        angle_id = item["id"] or angle_id_of(item["aspect"], item["name"])

        angle = None

        for existing in state["angles"]:
            if existing["id"] == angle_id:
                angle = existing
                break

        if not angle:
            same_aspect_count = 0
            for existing in state["angles"]:
                if existing["aspect"] == item["aspect"]:
                    same_aspect_count += 1
            if same_aspect_count >= MAX_ANGLES_PER_ASPECT:
                angle = nearest_angle(state["angles"], item["aspect"], item["name"])

        if not angle:
            angle = {
                "id": angle_id,
                "name": item["name"],
                "description": item["description"],
                "aspect": item["aspect"],
                "refs": [],
            }
            state["angles"].append(angle)

        for evidence in item["evidence"]:
            post = posts_by_id[evidence["postId"]]
            already_added = False
            for ref in angle["refs"]:
                if ref["id"] == post["id"]:
                    already_added = True
                    break
            if already_added:
                continue
            angle["refs"].append(
                {
                    "id": post["id"],
                    "page": page,
                    "platform": post["platform"],
                    "source": post["source"]["key"],
                    "interactions": post["interactions"],
                    "views": post["views"],
                    "postedAt": post["postedAt"],
                    "quote": evidence["quote"],
                    "stance": evidence.get("stance"),
                }
            )


def _count_analyzed_posts(state: dict[str, Any], posts: list[dict[str, Any]]) -> None:
    """Cộng số bài đã đọc theo nền tảng và ghi nhớ khoá nguồn (kênh) mới vào state. Không trả gì."""

    for post in posts:
        platform = post["platform"]
        state["analyzed"][platform] = state["analyzed"].get(platform, 0) + 1
        source_key = post["source"]["key"]

        if source_key:
            sources = state["sources"].setdefault(platform, [])
            if source_key not in sources:
                sources.append(source_key)


async def analyze_next_batch(movie_id: str) -> dict[str, Any]:
    """Đọc tiếp MỘT lô bài Premiere của phim (khoá Redis chống chạy trùng): lấy lô kế tiếp theo thứ tự đầu/khe, hỏi AI
    gom vào góc nhìn đã có hoặc tạo góc mới (có cache theo nội dung lô), cập nhật `state.json` trên R2 (góc, bài đã
    đọc, nguồn). Trả `{read, analyzed, ai_called, tokens}` hoặc lý do bỏ qua (`not_available`, `busy`).

    Args:
        movie_id: Mã định danh phim.
    """
    movie = await load_movie(movie_id)

    if not _available(movie):
        return {"movie_id": movie_id, "read": 0, "reason": "not_available"}
    redis = get_redis_client()
    lock_key = f"{_PREFIX}lock:{movie_id}"

    lock_token = await acquire_redis_lock(lock_key, 600)

    if lock_token is None:
        return {"movie_id": movie_id, "read": 0, "reason": "busy"}

    try:
        prefix = angles_dir(movie_id)
        state = await read_json(f"{prefix}/state.json") or empty_state()
        metas, kind = await _next_batch(movie_id, premiere_start(movie["premiereDate"]), state)

        if not metas:
            await write_json(f"{prefix}/state.json", state)
            return {"movie_id": movie_id, "read": 0}

        meta_ids = []

        for meta in metas:
            meta_ids.append(meta["id"])
        posts = await _load_posts(movie_id, meta_ids)
        readable = []

        for post in posts:
            if has_text(post["caption"]):
                readable.append(post)

        answer: dict[str, Any] = {"summary": "", "angles": []}
        ai_called = False
        tokens = 0

        if readable:
            answer, ai_called, tokens, retry = await _ask_angles(
                movie_id, movie, readable, metas[0]["id"], state, redis
            )
            if retry:
                await write_json(f"{prefix}/state.json", state)
                return {
                    "movie_id": movie_id,
                    "read": 0,
                    "reason": "ai_unparsed",
                    "ai_called": True,
                    "tokens": tokens,
                }

        page = state["pages"]

        if readable:
            await write_json(f"{prefix}/page-{page}.json", readable)
            state["pages"] += 1
        _add_angles_to_state(state, answer, readable, page)
        mark_read(state, metas, kind)
        _count_analyzed_posts(state, posts)
        state["updatedAt"] = datetime.now(tz=UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        state["failures"] = {}
        await write_json(f"{prefix}/state.json", state)

        return {
            "movie_id": movie_id,
            "read": len(metas),
            "analyzed": len(readable),
            "ai_called": ai_called,
            "tokens": tokens,
        }
    finally:
        await release_redis_lock(lock_key, lock_token)


# lượt chạy


async def _add_tokens(movie_id: str, tokens: int) -> int:
    """Cộng token đã dùng cho phim vào bộ đếm Redis (tokens = 0 thì chỉ đọc). Trả về tổng token tới giờ."""

    if not tokens:
        return int(await get_redis_client().get(f"{_PREFIX}tokens:{movie_id}") or 0)

    return int(await get_redis_client().incrby(f"{_PREFIX}tokens:{movie_id}", tokens))


async def _active_movies() -> list[str]:
    """Id các phim đang bật có ngày mở trong ACTIVE_DAYS ngày gần đây (mới nhất trước), cache Redis 30 phút. Trả về list id."""
    redis = get_redis_client()
    cached = await redis.get(f"{_PREFIX}active")

    if cached:
        return json.loads(cached)
    today = vn_day()
    since = vn_day(datetime.now(tz=UTC) - timedelta(days=ACTIVE_DAYS))
    opening = func.coalesce(_SETTINGS.c.premiere_date, _MOVIE.c.released_at)
    rows = await d1_exec(
        select(_MOVIE.c.id)
        .select_from(_MOVIE_DATES)
        .where(_MOVIE.c.enabled == 1, func.substr(opening, 1, 10).between(since, today))
        .order_by(opening.desc())
    )
    ids = []

    for row in rows or []:
        ids.append(row["id"])

    if rows is not None:
        await redis.set(f"{_PREFIX}active", json.dumps(ids), ex=1800)

    return ids


async def run_focus(focus: dict[str, Any]) -> dict[str, Any]:
    """Đọc liên tục các lô của phim ưu tiên tới FOCUS_TICK_SECONDS, dừng khi hết bài hoặc hết ngân sách token (khi đó xoá
    khoá focus). Trả về dict {focus, used, batches, read} (có thêm "stopped" khi dừng hẳn)."""
    movie_id = focus["movieId"]
    budget = int(focus.get("tokenBudget") or 0)
    started = time.monotonic()
    batches = read = 0
    used = await _add_tokens(movie_id, 0)

    while time.monotonic() - started < FOCUS_TICK_SECONDS:
        if budget and used >= budget:
            await get_redis_client().delete(REVIEW_FOCUS_KEY)
            return {"focus": movie_id, "stopped": "token_budget", "used": used, "batches": batches, "read": read}
        result = await analyze_next_batch(movie_id)
        used = await _add_tokens(movie_id, result.get("tokens", 0))

        if result.get("reason") == "busy":
            break

        if not result["read"] and not result.get("ai_called"):
            if result.get("reason") in (None, "not_available"):
                await get_redis_client().delete(REVIEW_FOCUS_KEY)
                return {"focus": movie_id, "stopped": "done", "used": used, "batches": batches, "read": read}
            break
        batches += 1
        read += result["read"]

    return {"focus": movie_id, "used": used, "batches": batches, "read": read}


async def run_tick() -> dict[str, Any] | None:
    """Một lượt: phim ưu tiên thì đọc liên tục tới FOCUS_TICK_SECONDS; không thì một lô của phim kế tiếp (xoay vòng)."""
    redis = get_redis_client()
    raw_focus = await redis.get(REVIEW_FOCUS_KEY)

    if raw_focus:
        try:
            focus = json.loads(raw_focus)
        except ValueError:
            focus = None

        if isinstance(focus, dict) and focus.get("movieId"):
            return await run_focus(focus)
    # 16/11/2026: trước đây mỗi lượt (~200 giây) chỉ một lô - tối đa ~430 lô/ngày dù trần cao hơn, không theo kịp bài mới.
    # Giờ đọc liên tiếp các phim (xoay vòng) tới TICK_SECONDS hoặc hết trần ngày.
    started = time.monotonic()
    done: list[dict[str, Any]] = []

    while time.monotonic() - started < TICK_SECONDS:
        result = await _one_rotation_step(redis)

        if result is None:
            break
        done.append(result)

        if result.get("skipped"):
            break

    if not done:
        return None

    ai_batches = 0
    read_total = 0
    movie_ids = set()

    for step_result in done:
        if step_result.get("ai_called"):
            ai_batches += 1
        read_total += step_result.get("read", 0)

        if step_result.get("movie_id"):
            movie_ids.add(step_result["movie_id"])
    summary: dict[str, Any] = {
        "batches": ai_batches,
        "read": read_total,
        "movies": sorted(movie_ids),
    }

    if done[-1].get("skipped"):
        summary["skipped"] = done[-1]["skipped"]

    return summary


async def _one_rotation_step(redis: Any) -> dict[str, Any] | None:
    """Một lô của phim kế tiếp có bài chưa đọc (thử tối đa 4 phim). None khi không phim nào có việc.

    Args:
        redis: Client Redis dùng cho thao tác.
    """
    cap_key = f"{_PREFIX}batches:{vn_day()}"
    used = int(await redis.get(cap_key) or 0)

    if used >= settings.review_angles_daily_batches:
        return {"skipped": "daily_cap", "used": used}
    movie_ids = await _active_movies()

    if not movie_ids:
        return None
    pointer_key = f"{_PREFIX}pointer"
    start = int(await redis.get(pointer_key) or 0)

    for step in range(min(len(movie_ids), 4)):
        index = (start + step) % len(movie_ids)

        try:
            result = await analyze_next_batch(movie_ids[index])
        except Exception as exc:  # noqa: BLE001 - một phim lỗi không chặn phim khác
            logger.warning("review_angles_batch_failed", movie_id=movie_ids[index], error=exc)
            result = {"movie_id": movie_ids[index], "read": 0}
        await _add_tokens(movie_ids[index], result.get("tokens", 0))

        if result.get("ai_called"):
            await redis.incr(cap_key)
            await redis.expire(cap_key, 2 * DAY_SECONDS)

        if result["read"] or result.get("ai_called"):
            await redis.set(pointer_key, (index + 1) % len(movie_ids))
            return result
    await redis.set(pointer_key, (start + 4) % len(movie_ids))

    return None

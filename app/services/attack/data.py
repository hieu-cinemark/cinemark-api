"""Đọc dữ liệu cho Attack Detection: số theo giờ (movie_comment_hourly), mốc sự kiện, bình luận chê gần đây (D1) và
embedding (file SQLite do scripts/jobs/embed_comments.py ghi trên cùng máy - VPS: timer cinemark-embed)."""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np
from sqlalchemy import func, literal_column, select, text

from app.core.time import vn_hour
from app.repositories.d1.comments.comment_hourly import movie_comment_hourly
from app.repositories.d1.posts.post_filters import relevant_post
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import comments as comments_table
from app.repositories.d1.tables import movie_events, movie_measure_settings, movies
from app.repositories.d1.tables import posts as posts_table

# Cùng file với scripts/jobs/embed_comments.py (DB_PATH).
EMBEDDINGS_PATH = Path(__file__).resolve().parents[3] / "data" / "comment_embeddings.sqlite"
EMBED_DIM = 384
# Trần số bình luận chê đọc mỗi lượt (48 giờ của phim đang nóng có thể vài nghìn).
NEGATIVE_LIMIT = 6000


async def load_hours(movie_id: str, now: datetime, days: int = 16) -> list[dict[str, Any]]:
    """[{"hour", "total", "negative"}] liên tục từng giờ VN tới hết giờ của `now`, giờ trống = 0.

    Args:
        movie_id: Mã định danh phim.
        now: Thời điểm dùng làm mốc để tính toán.
        days: Số ngày áp dụng (mặc định `16`).
    """
    first = now - timedelta(days=days)
    h = movie_comment_hourly
    rows = await d1_exec(
        select(h.c.hour, h.c.total, h.c.negative).where(h.c.movie_id == movie_id, h.c.hour >= vn_hour(first)),
        timeout=30.0,
    )
    by_hour = {r["hour"]: r for r in rows or []}
    out, cursor = [], first.replace(minute=0, second=0, microsecond=0)

    while cursor <= now:
        key = vn_hour(cursor)
        row = by_hour.get(key) or {}
        out.append({"hour": key, "total": int(row.get("total") or 0), "negative": int(row.get("negative") or 0)})
        cursor += timedelta(hours=1)

    return out


async def load_events(movie_id: str) -> list[str]:
    """Mốc sự kiện của phim (giờ VN 'YYYY-MM-DDTHH'): ngày chiếu sớm và ngày khởi chiếu (mốc ngày, giờ 00) cộng các mốc nhập tay
    trong bảng movie_events (có giờ thật). Bảng chưa có (Worker chưa tạo) thì chỉ dùng mốc ngày.

    Args:
        movie_id: Mã định danh phim.
    """
    m, s = movies.alias("m"), movie_measure_settings.alias("s")
    rows = await d1_exec(
        select(m.c.released_at, s.c.premiere_date)
        .select_from(m.outerjoin(s, s.c.movie_id == m.c.id))
        .where(m.c.id == movie_id)
        .limit(1)
    )
    row = (rows or [{}])[0]
    days = {str(v)[:10] for v in (row.get("premiere_date"), row.get("released_at")) if v}
    marks = {f"{day}T00" for day in days}
    manual = await d1_exec(select(movie_events.c.at).where(movie_events.c.movie_id == movie_id), quiet=True) or []

    for item in manual:
        try:
            marks.add(vn_hour(datetime.fromisoformat(str(item["at"]))))
        except ValueError, TypeError, KeyError:
            continue  # mốc nhập sai định dạng: bỏ qua, không chặn cả lượt tính

    return sorted(marks)


# 02/12/2026: index một phần theo giờ chỉ chứa bình luận chê. Đi từ bình luận chê trong khung giờ rồi mới nối sang bài của phim:
# đo Trại Buôn Người 10-12/10, cùng 2.000 kết quả: 5.920 dòng đọc / 225 ms thay vì 107.687 dòng / 1,9 giây (bản cũ duyệt mọi bài
# của phim qua idx_comments_post_time_all). Planner tự chọn idx_comments_sentiment_scraped_at (255 nghìn dòng / 23 giây) nên phải
# INDEXED BY, và điều kiện phải là chữ 'negative' (không phải tham số) để khớp WHERE của index. Index idx_comments_negative_time
# (COALESCE(posted_at, scraped_at)) WHERE sentiment = 'negative' do Drizzle/migration của cinemark quản lý.


async def load_negative_comments(movie_id: str, now: datetime, hours: int = 48) -> list[dict[str, Any]]:
    """Bình luận chê có nội dung (bỏ nhãn 'rule') của bài liên quan tới phim, đăng trong `hours` giờ trước `now`.

    Đi qua idx_comments_negative_time (xem comment ở trên); database chưa có index đó thì chạy bản cũ đi từ bài của phim
    (30/11/2026: lọc giờ theo COALESCE(posted_at, scraped_at) khớp idx_comments_post_time_all, "+c.sentiment" chặn index sentiment)."""
    c, p = comments_table.alias("c"), posts_table.alias("p")
    since = (now - timedelta(hours=hours)).astimezone(UTC).isoformat(timespec="seconds")
    until = now.astimezone(UTC).isoformat(timespec="seconds")
    at = func.coalesce(c.c.posted_at, c.c.scraped_at)
    columns = (
        c.c.id,
        c.c.author_id,
        c.c.author_name,
        c.c.post_id,
        c.c.platform,
        c.c.posted_at,
        func.substr(c.c.message, 1, 600).label("message"),
        c.c.reactions_count.label("likes"),
        p.c.url.label("post_url"),
        p.c.author.label("post_author"),  # dấu hiệu D: kênh của bài
    )
    common = (
        at >= since,
        at < until,
        p.c.movie_id == movie_id,
        relevant_post(p),
        func.coalesce(c.c.sentiment_source, "") != "rule",
    )
    fast = (
        select(*columns)
        .select_from(text("comments AS c INDEXED BY idx_comments_negative_time JOIN posts AS p ON p.id = c.post_id"))
        .where(text("c.sentiment = 'negative'"), *common)
        .order_by(at.desc())
        .limit(NEGATIVE_LIMIT)
    )
    rows = await d1_exec(fast, timeout=60.0, quiet=True)

    if rows is not None:
        return rows
    rows = await d1_exec(
        select(*columns)
        .select_from(p.join(c, p.c.id == c.c.post_id))
        .where(literal_column("+c.sentiment") == "negative", *common)
        .order_by(at.desc())
        .limit(NEGATIVE_LIMIT),
        timeout=60.0,
    )

    return rows or []


def load_vectors(comment_ids: list[str], path: Path = EMBEDDINGS_PATH) -> np.ndarray | None:
    """(n, EMBED_DIM) cùng thứ tự comment_ids, dòng chưa có embedding là vector 0. Chưa có file thì None (chỉ gom trùng chữ)."""

    if not comment_ids or not path.exists():
        return None
    out = np.zeros((len(comment_ids), EMBED_DIM), dtype=np.float32)
    index = {cid: i for i, cid in enumerate(comment_ids)}
    conn = sqlite3.connect(path)

    try:
        for start in range(0, len(comment_ids), 500):  # SQLite giới hạn số tham số
            chunk = comment_ids[start : start + 500]
            marks = ",".join("?" * len(chunk))
            sql = f"SELECT comment_id, embedding FROM comment_embeddings WHERE comment_id IN ({marks})"
            for cid, blob in conn.execute(sql, chunk):
                vector = np.frombuffer(blob, dtype=np.float16).astype(np.float32)
                if vector.shape[0] == EMBED_DIM:
                    out[index[cid]] = vector
    finally:
        conn.close()

    return out


def coverage(hours: list[dict[str, Any]], negatives: list[dict[str, Any]]) -> dict[str, int]:
    """Độ phủ cho verdict: bình luận 7 ngày (từ số theo giờ) và số nền tảng có bình luận chê gần đây."""

    return {
        "comments_7d": sum(h["total"] for h in hours[-24 * 7 :]),
        "platforms": len({r.get("platform") for r in negatives if r.get("platform")}),
    }

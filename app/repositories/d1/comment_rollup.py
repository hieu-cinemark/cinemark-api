"""Bảng tổng hợp bình luận theo phim x ngày - Social Topic (insights) và Social Buzz của cinemark đọc bảng này
thay vì đếm lại hàng triệu bình luận mỗi lần tính cache (17-44 giây, 1-5 triệu dòng mỗi câu, ~4 giờ D1 bận mỗi ngày - D1
chạy các câu của một database gần như lần lượt, nên request của người dùng xếp hàng sau).

    movie_comment_daily  (movie_id, day, platform, stage, sentiment, meaningful) -> n
    movie_comment_daily_v2 (movie_id, day, platform, stage, staged, sentiment, meaningful, seen_lag) -> n
    movie_aspect_daily   (movie_id, day, aspect) -> n
    movie_comment_group_daily (movie_id, day, platform, sentiment, after_premiere, grp) -> n

- day: ngày giờ Việt Nam của c.posted_at (chỉ ~20/2 triệu bình luận thiếu posted_at - bỏ qua);
- chỉ bình luận thuộc bài liên quan (RELEVANT_POST_SQL, cùng điều kiện RELEVANT_POST_FILTER của cinemark);
- stage = audience_stage ('' khi chưa gán), sentiment ('' khi chưa chấm), meaningful = sentiment_source khác 'rule'
  (MEANINGFUL_COMMENT_FILTER của cinemark); bảng khía cạnh chỉ đếm bình luận meaningful;
- stage 'da_xem' của bình luận đăng trước mốc có thể đã xem của phim (app/repositories/d1/watched_stage.py) ghi thành 'khac'.

movie_comment_daily_v2 (02/12/2026) là bảng cho tab Phim Việt Ranking, bảng cũ vẫn ghi song song trong giai đoạn chuyển tiếp:
- loại bình luận của bài hưởng ứng trend (posts.trend_post = 1);
- staged = 1 khi bình luận đã có giai đoạn khán giả THẬT. ViSoBERT ghi audience_stage = 'khac' làm placeholder và luật ghi
  'hong'/'khac' (app/ai/tasks/sentiment.py) nên không tính; stage_label.py gán nhãn thật và đặt stage_source ('model'/'rule');
  nhãn LLM (sentiment_source khác 'rule'/'visobert', kể cả NULL và 'jev' cũ) có giai đoạn do LLM chọn nên tính là thật;
- seen_lag = số ngày VN từ ngày đăng tới ngày first_seen_at (>= 0, NULL -> 0), làm tròn LÊN tới phần tử SEEN_AGES giống
  post rollup của cinemark (postRollupCore.ts: số bài như hệ thống thấy lúc hết ngày đăng + seen_age). Số bình luận hệ thống
  thấy lúc hết ngày đăng + A = tổng n của các dòng seen_lag <= A.

movie_comment_group_daily là số của "Bình luận đã thu thập theo chủ đề" trên Social Topic (cinemark api/lib/topicComments.ts):
chỉ bình luận gốc có chữ; grp = 'total' / 'icon' (bình luận gắn nhãn 'rule') / 'trend' (bài hưởng ứng trend) / 'none' (chưa có
chủ đề) / nhãn chủ đề như 'dien_vien:+'. after_premiere = bài đăng từ ngày chiếu sớm (hoặc ngày khởi chiếu) của phim trở đi,
cho giai đoạn Chiếu sớm / Chính thức. Đếm trực tiếp trên bình luận mất tới 107 giây với khoảng ngày rộng.

Tính lại theo NGUYÊN NGÀY (app/services/stats/rollup/comment_rollup.py): upsert số mới của ngày rồi xoá các dòng của ngày đó
không còn xuất hiện (đánh dấu bằng `run`) - không có lúc nào ngày đó trống. Đọc một ngày đi qua index comments(posted_at)
nên chỉ chạm bình luận của đúng ngày đó.
"""

from __future__ import annotations

import uuid
from datetime import date, timedelta

from app.clients.d1 import d1_query
from app.core.logging import get_logger
from app.repositories.d1.post_filters import RELEVANT_POST_SQL
from app.repositories.d1.watched_stage import clamped_stage_sql

logger = get_logger(__name__)

# Phải khớp SEEN_AGES của cinemark/apps/api/src/services/rollup/postRollupCore.ts.
SEEN_AGES = (0, 1, 2, 3, 4, 5, 6, 7, 10, 14, 21, 30, 45, 60, 90, 180, 365)

# Giai đoạn THẬT: có stage_source (stage_label.py đã xét), hoặc nhãn LLM; loại placeholder của ViSoBERT và nhãn luật.
STAGED_SQL = """(c.audience_stage IS NOT NULL
                 AND (c.stage_source IS NOT NULL OR COALESCE(c.sentiment_source, '') NOT IN ('rule', 'visobert')))"""

# Bucket seen_lag từ biểu thức số ngày `lag` (đã kẹp >= 0): làm tròn lên tới phần tử SEEN_AGES gần nhất, > 365 -> 365.
SEEN_LAG_BUCKET_SQL = (
    "CASE " + " ".join(f"WHEN lag <= {age} THEN {age}" for age in SEEN_AGES[:-1]) + f" ELSE {SEEN_AGES[-1]} END"
)

# Giai đoạn đã kẹp: 'da_xem' đăng trước mốc có thể đã xem của phim (chiếu sớm, không có thì khởi chiếu - 3 ngày) -> 'khac'.
# Lưới an toàn cho nhãn LLM cũ ("phim hay quá" dưới bài về phim chưa chiếu); cần LEFT JOIN movies m + movie_measure_settings s.
STAGE_SQL = f"COALESCE({clamped_stage_sql('c.audience_stage', 'c.posted_at')}, '')"
WATCHED_JOINS_SQL = (
    "LEFT JOIN movies m ON m.id = p.movie_id LEFT JOIN movie_measure_settings s ON s.movie_id = p.movie_id"
)

_ready = False


async def ensure_rollup_schema() -> bool:
    """Tạo bảng + index (một lần mỗi tiến trình). Index comments(posted_at) dựng trên ~2 triệu dòng có thể mất cả phút -
    timeout dài, và chỉ chạy một lần (IF NOT EXISTS)."""
    global _ready
    if _ready:
        return True
    statements = (
        """CREATE TABLE IF NOT EXISTS movie_comment_daily (
            movie_id TEXT NOT NULL,
            day TEXT NOT NULL,
            platform TEXT NOT NULL,
            stage TEXT NOT NULL,
            sentiment TEXT NOT NULL,
            meaningful INTEGER NOT NULL,
            n INTEGER NOT NULL,
            run TEXT NOT NULL,
            PRIMARY KEY (movie_id, day, platform, stage, sentiment, meaningful)
        )""",
        "CREATE INDEX IF NOT EXISTS idx_movie_comment_daily_day ON movie_comment_daily(day)",
        """CREATE TABLE IF NOT EXISTS movie_comment_daily_v2 (
            movie_id TEXT NOT NULL,
            day TEXT NOT NULL,
            platform TEXT NOT NULL,
            stage TEXT NOT NULL,
            staged INTEGER NOT NULL,
            sentiment TEXT NOT NULL,
            meaningful INTEGER NOT NULL,
            seen_lag INTEGER NOT NULL,
            n INTEGER NOT NULL,
            run TEXT NOT NULL,
            PRIMARY KEY (movie_id, day, platform, stage, staged, sentiment, meaningful, seen_lag)
        )""",
        "CREATE INDEX IF NOT EXISTS idx_movie_comment_daily_v2_day ON movie_comment_daily_v2(day)",
        """CREATE TABLE IF NOT EXISTS movie_aspect_daily (
            movie_id TEXT NOT NULL,
            day TEXT NOT NULL,
            aspect TEXT NOT NULL,
            n INTEGER NOT NULL,
            run TEXT NOT NULL,
            PRIMARY KEY (movie_id, day, aspect)
        )""",
        "CREATE INDEX IF NOT EXISTS idx_movie_aspect_daily_day ON movie_aspect_daily(day)",
        """CREATE TABLE IF NOT EXISTS movie_comment_group_daily (
            movie_id TEXT NOT NULL,
            day TEXT NOT NULL,
            platform TEXT NOT NULL,
            sentiment TEXT NOT NULL,
            after_premiere INTEGER NOT NULL,
            grp TEXT NOT NULL,
            n INTEGER NOT NULL,
            run TEXT NOT NULL,
            PRIMARY KEY (movie_id, day, platform, sentiment, after_premiere, grp)
        )""",
        "CREATE INDEX IF NOT EXISTS idx_movie_comment_group_daily_day ON movie_comment_group_daily(day)",
        "CREATE INDEX IF NOT EXISTS idx_comments_posted_at ON comments(posted_at)",
    )
    if not await _ensure_comment_columns():
        return False
    for sql in statements:
        if await d1_query(sql, timeout=600.0) is None:
            logger.warning("comment_rollup_schema_failed", sql=sql.split("(")[0][:80])
            return False
    _ready = True
    return True


async def _ensure_comment_columns() -> bool:
    """stage_source (thêm bởi scripts/jobs/stage_label.py) và first_seen_at có thể chưa có trên D1 - câu v2 đọc cả hai."""
    rows = await d1_query("PRAGMA table_info(comments)")
    if rows is None:
        return False
    cols = {row.get("name") for row in rows}
    for column in ("stage_source", "first_seen_at"):
        if column not in cols and await d1_query(f"ALTER TABLE comments ADD COLUMN {column} TEXT", quiet=True) is None:
            logger.warning("comment_rollup_column_failed", column=column)
            return False
    return True


def _utc_bounds(day: str) -> tuple[str, str]:
    """Ngày giờ VN -> [00:00 VN, 00:00 VN hôm sau) dạng chuỗi UTC so được với posted_at ('YYYY-MM-DDTHH:MM:SS+00:00')."""
    start = date.fromisoformat(day) - timedelta(days=1)
    return f"{start.isoformat()}T17:00:00", f"{day}T17:00:00"


async def rebuild_day(day: str) -> bool:
    """Tính lại mọi dòng của một ngày VN cho mọi phim. False khi D1 lỗi (giữ số cũ của ngày đó)."""
    if not await ensure_rollup_schema():
        return False
    start, end = _utc_bounds(day)
    run = uuid.uuid4().hex[:12]
    steps = (
        (
            f"""INSERT INTO movie_comment_daily (movie_id, day, platform, stage, sentiment, meaningful, n, run)
                SELECT p.movie_id, ?3, p.platform, {STAGE_SQL}, COALESCE(c.sentiment, ''),
                       COALESCE(c.sentiment_source, '') != 'rule', COUNT(*), ?4
                FROM comments c JOIN posts p ON p.id = c.post_id {WATCHED_JOINS_SQL}
                WHERE c.posted_at >= ?1 AND c.posted_at < ?2 AND p.movie_id IS NOT NULL AND {RELEVANT_POST_SQL}
                GROUP BY 1, 3, 4, 5, 6
                ON CONFLICT (movie_id, day, platform, stage, sentiment, meaningful) DO UPDATE SET
                    n = excluded.n, run = excluded.run""",
            [start, end, day, run],
        ),
        ("DELETE FROM movie_comment_daily WHERE day = ?1 AND run != ?2", [day, run]),
        (
            f"""INSERT INTO movie_comment_daily_v2 (movie_id, day, platform, stage, staged, sentiment, meaningful, seen_lag, n, run)
                WITH base AS (
                    SELECT p.movie_id, p.platform, {STAGE_SQL} AS stage, {STAGED_SQL} AS staged,
                           COALESCE(c.sentiment, '') AS sentiment, COALESCE(c.sentiment_source, '') != 'rule' AS meaningful,
                           MAX(0, COALESCE(CAST(julianday(date(c.first_seen_at, '+7 hours')) - julianday(?3) + 0.5 AS INTEGER), 0)) AS lag
                    FROM comments c JOIN posts p ON p.id = c.post_id {WATCHED_JOINS_SQL}
                    WHERE c.posted_at >= ?1 AND c.posted_at < ?2 AND p.movie_id IS NOT NULL AND {RELEVANT_POST_SQL}
                      AND COALESCE(p.trend_post, 0) = 0
                )
                SELECT movie_id, ?3, platform, stage, staged, sentiment, meaningful, {SEEN_LAG_BUCKET_SQL}, COUNT(*), ?4
                FROM base GROUP BY 1, 3, 4, 5, 6, 7, 8
                ON CONFLICT (movie_id, day, platform, stage, staged, sentiment, meaningful, seen_lag) DO UPDATE SET
                    n = excluded.n, run = excluded.run""",
            [start, end, day, run],
        ),
        ("DELETE FROM movie_comment_daily_v2 WHERE day = ?1 AND run != ?2", [day, run]),
        (
            f"""INSERT INTO movie_aspect_daily (movie_id, day, aspect, n, run)
                SELECT p.movie_id, ?3, je.value, COUNT(*), ?4
                FROM comments c JOIN posts p ON p.id = c.post_id, json_each(c.aspects) je
                WHERE c.posted_at >= ?1 AND c.posted_at < ?2 AND p.movie_id IS NOT NULL AND {RELEVANT_POST_SQL}
                  AND COALESCE(p.trend_post, 0) = 0 AND COALESCE(c.sentiment_source, '') != 'rule' AND c.aspects IS NOT NULL AND c.aspects != '[]'
                GROUP BY 1, 3
                ON CONFLICT (movie_id, day, aspect) DO UPDATE SET n = excluded.n, run = excluded.run""",
            [start, end, day, run],
        ),
        ("DELETE FROM movie_aspect_daily WHERE day = ?1 AND run != ?2", [day, run]),
        (
            f"""INSERT INTO movie_comment_group_daily (movie_id, day, platform, sentiment, after_premiere, grp, n, run)
                WITH base AS (
                    SELECT p.movie_id, p.platform, COALESCE(c.sentiment, '') AS sentiment, c.aspects,
                           COALESCE(p.posted_at >= strftime('%Y-%m-%dT%H:%M:%S', substr(COALESCE(s.premiere_date, m.released_at), 1, 10), '-7 hours'), 0)
                               AS after_premiere,
                           COALESCE(c.sentiment_source, '') != 'rule' AS meaningful, COALESCE(p.trend_post, 0) = 1 AS trend
                    FROM comments c JOIN posts p ON p.id = c.post_id
                    LEFT JOIN movies m ON m.id = p.movie_id LEFT JOIN movie_measure_settings s ON s.movie_id = p.movie_id
                    WHERE c.posted_at >= ?1 AND c.posted_at < ?2 AND p.movie_id IS NOT NULL AND {RELEVANT_POST_SQL}
                      AND c.parent_external_id IS NULL AND TRIM(COALESCE(c.message, '')) != ''
                )
                SELECT movie_id, ?3, platform, sentiment, after_premiere, grp, COUNT(*), ?4 FROM (
                    SELECT movie_id, platform, sentiment, after_premiere, CASE WHEN meaningful THEN 'total' ELSE 'icon' END AS grp FROM base
                        WHERE NOT (meaningful AND trend)
                    UNION ALL SELECT movie_id, platform, sentiment, after_premiere, 'trend' FROM base WHERE meaningful AND trend
                    UNION ALL SELECT movie_id, platform, sentiment, after_premiere, 'none' FROM base
                        WHERE meaningful AND NOT trend AND (aspects IS NULL OR aspects IN ('', '[]'))
                    UNION ALL SELECT b.movie_id, b.platform, b.sentiment, b.after_premiere, je.value FROM base b, json_each(b.aspects) je
                        WHERE b.meaningful AND NOT b.trend AND b.aspects IS NOT NULL AND b.aspects NOT IN ('', '[]')
                )
                GROUP BY 1, 3, 4, 5, 6
                ON CONFLICT (movie_id, day, platform, sentiment, after_premiere, grp) DO UPDATE SET n = excluded.n, run = excluded.run""",
            [start, end, day, run],
        ),
        ("DELETE FROM movie_comment_group_daily WHERE day = ?1 AND run != ?2", [day, run]),
    )
    for sql, params in steps:
        if await d1_query(sql, params, timeout=120.0) is None:
            logger.warning("comment_rollup_day_failed", day=day, step=sql.split()[0])
            return False
    return True

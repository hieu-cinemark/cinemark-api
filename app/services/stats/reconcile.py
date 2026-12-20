"""Dựng lại và đối soát bảng thống kê theo ngày từ dữ liệu nguồn: dựng toàn bộ, trừ phần đã xoá, đối soát các ngày gần đây."""

from __future__ import annotations

from typing import Any

from sqlalchemy import (
    bindparam,
    case,
    delete,
    exists,
    func,
    literal_column,
    select,
    update,
)
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from app.core.logging import get_logger
from app.core.time import add_days, today_vn, vn_day_key, vn_day_range_utc, vn_day_sql
from app.repositories.d1.sql import compile_sql
from app.repositories.d1.tables import comments as comments_table
from app.repositories.d1.tables import posts as posts_table
from app.repositories.stats.hourly import FIRST_SEEN_COMPLETE_SINCE
from app.repositories.stats.stats_tables import (
    _as_int,
    keyword_daily,
    note_rollup_failure,
    platform_daily,
    run_stats_query,
)

logger = get_logger(__name__)

# các câu tổng hợp (INSERT ... SELECT ... ON CONFLICT)
# Ngày của một dòng = ngày VN (UTC+7) của first_seen_at, không có thì scraped_at (dòng cũ hơn
# cột first_seen_at). Ngày tính bằng SQL để INDEX (day, ...) dùng được.

_ZERO = literal_column("0")


# Chỉ đếm bình luận còn bài gốc trong posts: bình luận "mồ côi" (bài đã bị xoá) không phải dữ liệu đang dùng
# và từng làm tổng bình luận phình từ ~2,75 triệu lên ~7,7 triệu (19/12/2026). Tra theo khoá chính posts.id.
_HAS_PARENT_POST = exists().where(posts_table.c.id == comments_table.c.post_id)


def _day_of(first_seen: Any, scraped: Any) -> Any:
    """Ngày VN của COALESCE(first_seen_at, scraped_at) - ngày xếp của một dòng."""

    return vn_day_sql(func.coalesce(first_seen, scraped))


def _platform_posts_insert() -> Any:
    """Bài theo (day, platform) - upsert, ghi đè posts/last_scraped_at (dòng cũ có thể đã có)."""
    day = _day_of(posts_table.c.first_seen_at, posts_table.c.scraped_at)
    source = (
        select(
            day.label("day"),
            posts_table.c.platform.label("platform"),
            func.count().label("posts"),
            _ZERO.label("comments"),
            func.max(posts_table.c.scraped_at).label("last_scraped_at"),
        )
        .where(posts_table.c.scraped_at.is_not(None), func.length(posts_table.c.scraped_at) >= 10)
        .group_by(day, posts_table.c.platform)
    )
    stmt = sqlite_insert(platform_daily).from_select(
        ["day", "platform", "posts", "comments", "last_scraped_at"], source
    )

    return stmt.on_conflict_do_update(
        index_elements=["day", "platform"],
        set_={"posts": stmt.excluded.posts, "last_scraped_at": stmt.excluded.last_scraped_at},
    )


def _platform_comments_insert() -> Any:
    """Comment theo (day, platform) - GHI ĐÈ cột comments của dòng bài đã có (bước posts vừa điền comments = 0).

    Ghi đè thay vì cộng dồn để chạy lại (D1 thử lại sau 7429 / timeout) không nhân đôi số - 19/12 từng bị x2.
    """
    day = _day_of(comments_table.c.first_seen_at, comments_table.c.scraped_at)
    source = (
        select(
            day.label("day"),
            comments_table.c.platform.label("platform"),
            _ZERO.label("posts"),
            func.count().label("comments"),
            func.max(comments_table.c.scraped_at).label("last_scraped_at"),
        )
        .where(
            comments_table.c.scraped_at.is_not(None),
            func.length(comments_table.c.scraped_at) >= 10,
            _HAS_PARENT_POST,
        )
        .group_by(day, comments_table.c.platform)
    )
    stmt = sqlite_insert(platform_daily).from_select(
        ["day", "platform", "posts", "comments", "last_scraped_at"], source
    )
    newer = stmt.excluded.last_scraped_at > func.coalesce(platform_daily.c.last_scraped_at, "")

    return stmt.on_conflict_do_update(
        index_elements=["day", "platform"],
        set_={
            "comments": stmt.excluded.comments,
            "last_scraped_at": case((newer, stmt.excluded.last_scraped_at), else_=platform_daily.c.last_scraped_at),
        },
    )


def _keyword_posts_insert() -> Any:
    """Bài theo (day, keyword_id) - upsert, ghi đè posts/last_scraped_at."""
    day = _day_of(posts_table.c.first_seen_at, posts_table.c.scraped_at)
    source = (
        select(
            day.label("day"),
            posts_table.c.keyword_id.label("keyword_id"),
            posts_table.c.platform.label("platform"),
            func.count().label("posts"),
            _ZERO.label("comments"),
            func.max(posts_table.c.scraped_at).label("last_scraped_at"),
        )
        .where(
            posts_table.c.keyword_id.is_not(None),
            posts_table.c.scraped_at.is_not(None),
            func.length(posts_table.c.scraped_at) >= 10,
        )
        .group_by(day, posts_table.c.keyword_id, posts_table.c.platform)
    )
    stmt = sqlite_insert(keyword_daily).from_select(
        ["day", "keyword_id", "platform", "posts", "comments", "last_scraped_at"], source
    )

    return stmt.on_conflict_do_update(
        index_elements=["day", "keyword_id"],
        set_={"posts": stmt.excluded.posts, "last_scraped_at": stmt.excluded.last_scraped_at},
    )


def _keyword_comments_insert() -> Any:
    """Comment theo (day, keyword_id), qua bài cha - GHI ĐÈ cột comments (chạy lại không nhân đôi)."""
    comment_alias = comments_table.alias("c")
    post_alias = posts_table.alias("p")
    day = _day_of(comment_alias.c.first_seen_at, comment_alias.c.scraped_at)
    source = (
        select(
            day.label("day"),
            post_alias.c.keyword_id.label("keyword_id"),
            comment_alias.c.platform.label("platform"),
            _ZERO.label("posts"),
            func.count().label("comments"),
            func.max(comment_alias.c.scraped_at).label("last_scraped_at"),
        )
        .select_from(comment_alias.join(post_alias, post_alias.c.id == comment_alias.c.post_id))
        .where(
            post_alias.c.keyword_id.is_not(None),
            comment_alias.c.scraped_at.is_not(None),
            func.length(comment_alias.c.scraped_at) >= 10,
        )
        .group_by(day, post_alias.c.keyword_id, comment_alias.c.platform)
    )
    stmt = sqlite_insert(keyword_daily).from_select(
        ["day", "keyword_id", "platform", "posts", "comments", "last_scraped_at"], source
    )
    newer = stmt.excluded.last_scraped_at > func.coalesce(keyword_daily.c.last_scraped_at, "")

    return stmt.on_conflict_do_update(
        index_elements=["day", "keyword_id"],
        set_={
            "comments": stmt.excluded.comments,
            "last_scraped_at": case((newer, stmt.excluded.last_scraped_at), else_=keyword_daily.c.last_scraped_at),
        },
    )


async def rebuild_from_source() -> dict[str, int]:
    """Xoá sạch + điền lại cả hai bảng tổng hợp từ posts/comments. Chạy bằng tay
    (scripts/jobs/rebuild_stats_summaries.py) và sau mỗi lượt dọn bài không liên quan có xoá
    dòng (app/services/relevance/cleanup.py). Các lệnh INSERT cho posts dùng upsert vì ingest
    consumer có thể tạo lại một dòng (day, platform) giữa lúc DELETE và lúc điền lại.

    Ngày = first_seen_at (ngày thấy lần đầu). Dòng cũ hơn cột đó không có first_seen_at nên rơi
    về scraped_at - tức ngày cào lại gần nhất, không phải ngày thu thập thật; số các ngày đó chỉ là xấp xỉ."""
    # Phép tổng hợp toàn bảng có thể vượt timeout HTTP mặc định 10s của D1.
    slow = 120.0
    await run_stats_query(delete(platform_daily), timeout=slow)
    await run_stats_query(delete(keyword_daily), timeout=slow)

    # Bài theo nền tảng
    result = await run_stats_query(_platform_posts_insert(), timeout=slow)

    if result is None:
        raise RuntimeError("Không tổng hợp lại được bài viết theo nền tảng")
    # Comment theo nền tảng (cộng vào các dòng day/platform đã có)
    result = await run_stats_query(_platform_comments_insert(), timeout=slow)

    if result is None:
        raise RuntimeError("Không tổng hợp lại được bình luận theo nền tảng")
    # Bài theo từ khoá
    result = await run_stats_query(_keyword_posts_insert(), timeout=slow)

    if result is None:
        raise RuntimeError("Không tổng hợp lại được bài viết theo từ khoá")
    # Comment theo từ khoá, qua bài cha
    result = await run_stats_query(_keyword_comments_insert(), timeout=slow)

    if result is None:
        raise RuntimeError("Không tổng hợp lại được bình luận theo từ khoá")

    platform_rows = await run_stats_query(select(func.count().label("n")).select_from(platform_daily))
    keyword_rows = await run_stats_query(select(func.count().label("n")).select_from(keyword_daily))

    if platform_rows:
        platform_count = _as_int(platform_rows[0].get("n"))
    else:
        platform_count = _as_int(None)

    if keyword_rows:
        keyword_count = _as_int(keyword_rows[0].get("n"))
    else:
        keyword_count = _as_int(None)

    return {
        "platform_days": platform_count,
        "keyword_days": keyword_count,
    }


async def subtract_deleted(posts: list[dict[str, Any]], comments: list[dict[str, Any]]) -> None:
    """Trừ các bài/comment vừa bị xoá khỏi hai bảng tổng hợp (theo ngày first_seen_at, không có thì scraped_at - cùng cách
    rebuild_from_source xếp ngày), không bao giờ xuống dưới 0. Rẻ hơn hẳn dựng lại toàn bộ sau mỗi lượt dọn."""

    def day(row: dict[str, Any]) -> str:
        """Ngày (YYYY-MM-DD) tính cho một dòng: first_seen_at, không có thì scraped_at. Trả về chuỗi.

        Args:
            row: Một bản ghi nguồn.
        """

        stamp = row.get("first_seen_at") or row.get("scraped_at")

        if not stamp:
            return ""

        return vn_day_key(str(stamp))

    keyword_of = {}

    for post in posts:
        keyword_of[post["id"]] = post.get("keyword_id")
    platform_rows: dict[tuple[str, str, str], int] = {}
    keyword_rows: dict[tuple[str, str, str], int] = {}

    for kind, rows in (("posts", posts), ("comments", comments)):
        for row in rows:
            platform_key = (kind, day(row), row.get("platform") or "")
            platform_rows[platform_key] = platform_rows.get(platform_key, 0) + 1
            if kind == "posts":
                keyword_id = row.get("keyword_id")
            else:
                keyword_id = keyword_of.get(row.get("post_id"))
            if keyword_id:
                keyword_key = (kind, day(row), keyword_id)
                keyword_rows[keyword_key] = keyword_rows.get(keyword_key, 0) + 1

    for (kind, day_value, platform), count in platform_rows.items():
        table = platform_daily
        sql, params = compile_sql(
            update(table)
            .where(table.c.day == day_value, table.c.platform == platform)
            .values(**{kind: func.max(_ZERO, table.c[kind] - count)})
        )
        await run_stats_query(sql, params)

    for (kind, day_value, keyword_id), count in keyword_rows.items():
        table = keyword_daily
        sql, params = compile_sql(
            update(table)
            .where(table.c.day == day_value, table.c.keyword_id == keyword_id)
            .values(**{kind: func.max(_ZERO, table.c[kind] - count)})
        )
        await run_stats_query(sql, params)


def _reconcile_statements(since: str) -> tuple[tuple[Any, str], ...]:
    """Bốn câu upsert GHI ĐÈ (không cộng dồn, không DELETE) cho các ngày gần nhất.

    Mỗi câu dùng CHUNG một tham số `since` (mốc UTC bắt đầu của ngày VN đầu tiên) - bind param tên "since" để cả bốn câu
    có cùng một bộ tham số, đối chiếu được khi D1 quá tải giữa chừng."""
    since_param = bindparam("since", value=since)

    def platform(source: Any, metric: str) -> Any:
        stmt = sqlite_insert(platform_daily).from_select(
            ["day", "platform", "posts", "comments", "last_scraped_at"], source
        )

        return stmt.on_conflict_do_update(
            index_elements=["day", "platform"],
            set_={
                metric: stmt.excluded[metric],
                "last_scraped_at": func.max(
                    func.coalesce(platform_daily.c.last_scraped_at, ""), stmt.excluded.last_scraped_at
                ),
            },
        )

    def keyword(source: Any, metric: str) -> Any:
        stmt = sqlite_insert(keyword_daily).from_select(
            ["day", "keyword_id", "platform", "posts", "comments", "last_scraped_at"], source
        )

        return stmt.on_conflict_do_update(
            index_elements=["day", "keyword_id"],
            set_={
                metric: stmt.excluded[metric],
                "last_scraped_at": func.max(
                    func.coalesce(keyword_daily.c.last_scraped_at, ""), stmt.excluded.last_scraped_at
                ),
            },
        )

    post_day = vn_day_sql(posts_table.c.first_seen_at)
    comment_day = vn_day_sql(comments_table.c.first_seen_at)

    platform_posts = (
        select(
            post_day.label("day"),
            posts_table.c.platform.label("platform"),
            func.count().label("posts"),
            _ZERO.label("comments"),
            func.max(posts_table.c.scraped_at).label("last_scraped_at"),
        )
        .where(posts_table.c.scraped_at >= since_param, posts_table.c.first_seen_at >= since_param)
        .group_by(post_day, posts_table.c.platform)
    )
    platform_comments = (
        select(
            comment_day.label("day"),
            comments_table.c.platform.label("platform"),
            _ZERO.label("posts"),
            func.count().label("comments"),
            func.max(comments_table.c.scraped_at).label("last_scraped_at"),
        )
        .where(
            comments_table.c.scraped_at >= since_param,
            comments_table.c.first_seen_at >= since_param,
            _HAS_PARENT_POST,
        )
        .group_by(comment_day, comments_table.c.platform)
    )
    keyword_posts = (
        select(
            post_day.label("day"),
            posts_table.c.keyword_id.label("keyword_id"),
            posts_table.c.platform.label("platform"),
            func.count().label("posts"),
            _ZERO.label("comments"),
            func.max(posts_table.c.scraped_at).label("last_scraped_at"),
        )
        .where(
            posts_table.c.keyword_id.is_not(None),
            posts_table.c.scraped_at >= since_param,
            posts_table.c.first_seen_at >= since_param,
        )
        .group_by(post_day, posts_table.c.keyword_id, posts_table.c.platform)
    )
    comment_alias = comments_table.alias("c")
    post_alias = posts_table.alias("p")
    alias_comment_day = vn_day_sql(comment_alias.c.first_seen_at)
    keyword_comments = (
        select(
            alias_comment_day.label("day"),
            post_alias.c.keyword_id.label("keyword_id"),
            comment_alias.c.platform.label("platform"),
            _ZERO.label("posts"),
            func.count().label("comments"),
            func.max(comment_alias.c.scraped_at).label("last_scraped_at"),
        )
        .select_from(comment_alias.join(post_alias, post_alias.c.id == comment_alias.c.post_id))
        .where(
            post_alias.c.keyword_id.is_not(None),
            comment_alias.c.scraped_at >= since_param,
            comment_alias.c.first_seen_at >= since_param,
        )
        .group_by(alias_comment_day, post_alias.c.keyword_id, comment_alias.c.platform)
    )

    return (
        (platform(platform_posts, "posts"), "platform posts"),
        (platform(platform_comments, "comments"), "platform comments"),
        (keyword(keyword_posts, "posts"), "keyword posts"),
        (keyword(keyword_comments, "comments"), "keyword comments"),
    )


async def reconcile_recent_days(days: int = 2) -> bool:
    """Tính lại hai bảng tổng hợp cho `days` ngày gần nhất (ngày VN, giống cột day) từ posts/comments - bản nhẹ của
    rebuild_from_source để chạy mỗi giờ (D1 quá tải "7429 overloaded" làm các lần cộng dồn của ingest thất
    bại -> bảng tổng hợp đếm thiếu, dashboard hiện số sai). Chỉ quét các ngày đó qua index scraped_at, không đụng ngày cũ.
    Không DELETE: mọi upsert GHI ĐÈ giá trị bằng số đếm từ bảng gốc, nên một bước lỗi giữa chừng (đúng lúc D1 quá tải)
    chỉ để lại số cũ, không xoá trắng số liệu hôm nay.

    Đếm theo NGÀY THẤY LẦN ĐẦU (first_seen_at), giống record_post/record_comment chỉ cộng dòng mới. scraped_at bị
    ghi lại mỗi lần cào lại bài/comment cũ, nên đếm theo nó (bản 28/10) biến cả chục nghìn lượt cập nhật TikTok thành
    "bài mới trong ngày". Lọc thêm scraped_at >= since chỉ để dùng index (first_seen_at <= scraped_at luôn đúng).

    Args:
        days: Số ngày áp dụng (mặc định `2`).
    """
    since_day = add_days(today_vn().isoformat(), -(max(days, 1) - 1))
    # Trước ngày này first_seen_at chưa ghi đủ cho mọi dòng mới - đừng ghi đè các ngày đó bằng số đếm thiếu.
    since_day = max(since_day, FIRST_SEEN_COMPLETE_SINCE)
    # Mốc UTC của 00:00 giờ VN ngày đó - so thẳng với cột timestamp (dùng được index scraped_at).
    since = vn_day_range_utc(since_day)[0]
    slow = 60.0

    for stmt, label in _reconcile_statements(since):
        # Biến câu thành chuỗi + tham số ngay ở đây: cả bốn câu dùng CHUNG một bộ tham số
        # (đối chiếu được khi D1 quá tải giữa chừng), và run_stats_query nhận cả hai kiểu.
        sql, params = compile_sql(stmt)

        if await run_stats_query(sql, params, timeout=slow) is None:
            await note_rollup_failure("stats_reconcile", step=label, since=since)
            return False
    logger.info("stats_reconciled", since=since)

    return True

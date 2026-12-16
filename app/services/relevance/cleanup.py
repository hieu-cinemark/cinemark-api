"""Dọn dữ liệu bài không liên quan khỏi D1 hằng ngày.

Xoá các bài mà pipeline phân loại độ liên quan đã gắn nhãn not_related (cùng comment,
snapshot tương tác và phụ đề của chúng) sau khi mang nhãn đó đủ grace_hours. Từ 05/12/2026 thêm nhóm bài
'uncertain' + keyword_match=0 của các nền tảng trong UNCERTAIN_PURGE_PLATFORMS (YouTube/TikTok: mẫu đo ~90% là rác);
uncertain của Threads/Facebook vẫn được giữ vì ~30% là bài thật. Mọi đường đọc
vốn đã lọc bỏ những bài này (RELEVANT_POST_SQL trong app/repositories/d1/posts/posts.py,
query social-topic của worker), nên chúng chỉ tốn chỗ lưu và lượt đọc dòng trên D1.

Mỗi lượt chạy quét một lần để chọn ra các id cần xoá (tối đa MAX_BATCHES *
BATCH_SIZE, id cũ nhất trước); sau đó xoá theo từng lô trên đúng các id đó, bảng con
trước bài, để không bao giờ còn sót comment của một bài đã bị xoá, và nếu crash giữa
chừng thì lượt sau chỉ việc làm tiếp. Hàng tồn lớn được xử lý dần qua nhiều ngày thay
vì trong một lượt dài - mỗi câu lệnh nằm gọn trong giới hạn thời gian mỗi câu lệnh
của D1, và cả lượt chạy luôn thấp xa so với giới hạn rate của Cloudflare API mà
dashboard và ingest dùng chung.

Việc dọn `dropped_posts` lịch sử đã bỏ - lake writer (app/workers/lake_writer/main.py)
giờ giữ kho lưu trữ mọi quyết định loại bài qua topic Kafka ingest_decisions (xem
app/clients/kafka.py:publish_ingest_decision), nên trong D1 không còn gì để xoá theo
tuổi nữa."""

from __future__ import annotations

import asyncio
import gzip
import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sqlalchemy import bindparam, delete, exists, func, literal_column, or_, select, text, union, update

from app.clients.databases.lake import lake_configured, put_object
from app.clients.databases.redis import get_redis_client
from app.core.config import settings
from app.core.logging import get_logger
from app.repositories.d1.posts.transcripts import post_transcripts
from app.repositories.d1.sql import compile_sql, json_values
from app.repositories.d1.tables import comments as comments_table
from app.repositories.d1.tables import (
    movie_scene_labels,
    movie_scenes,
    movies,
    post_comment_value,
    post_engagement_snapshots,
    post_visuals,
)
from app.repositories.d1.tables import posts as posts_table
from app.services.accounts.config_db.cleanup import (
    get_cleanup_settings,
    record_cleanup_run_finish,
    record_cleanup_run_start,
)
from app.services.relevance.relevance_rules import film_context_reason
from app.services.stats.reconcile import subtract_deleted

logger = get_logger(__name__)

BATCH_SIZE = 500
MAX_BATCHES = 60
# Nghỉ giữa hai lô xoá để D1 không quá tải (lỗi 7429 - storage object bị reset khi một câu chạy quá lâu).
BATCH_PAUSE_SECONDS = 2.0
# Nền tảng mà bài 'uncertain' + keyword_match=0 cũng bị dọn (đo 05/12/2026: YouTube/TikTok ~90% rác). Threads/Facebook
# KHÔNG nằm đây: uncertain của chúng ~30% là bài thật nên giữ (ẩn nhưng gán nhãn lại được).
UNCERTAIN_PURGE_PLATFORMS = ("youtube", "tiktok")
# Thử lại cả câu khi D1 trả lỗi (d1_query đã tự backoff 7429 vài lần; đây là lớp ngoài cho lượt chạy tay dài).
_RUN_RETRIES = 3
_RUN_RETRY_SLEEP_SECONDS = 30.0

# Bảng post_comment_value và post_visuals khai ở app/repositories/d1/tables.py (dùng chung với
# crawl/comment_value.py và scripts/jobs/post_visuals.py).

# Thời gian ân hạn tính từ lúc bài bị gắn nhãn not_related, không phải lúc được crawl -
# một lượt gắn nhãn lại hạ cấp các bài cũ vẫn phải chừa cho người vận hành đủ
# grace_hours để phát hiện và hoàn tác.
# Mốc ân hạn lấy bằng strftime('now', ?) - giữ nguyên dạng SQL thuần vì đây là điều kiện
# dùng lại ở nhiều câu; :grace là tham số do SQLAlchemy bind khi dựng câu.
_ELIGIBLE_SQL = (
    "{prefix}relevance_label = 'not_related' "
    "AND COALESCE({prefix}relevance_labeled_at, {prefix}scraped_at) "
    "< strftime('%Y-%m-%dT%H:%M:%S', 'now', :grace)"
)

# Nhóm uncertain: dùng index (keyword_match, scraped_at) - `keyword_match = 0 AND scraped_at < mốc` là khoảng trên index, còn
# COALESCE(relevance_labeled_at, scraped_at) là điều kiện ân hạn thật (bài uncertain có thể chưa có relevance_labeled_at).
# Danh sách nền tảng lấy từ hằng UNCERTAIN_PURGE_PLATFORMS (hằng nội bộ, không phải đầu vào người dùng).
_ELIGIBLE_UNCERTAIN_SQL = (
    "{prefix}keyword_match = 0 AND {prefix}scraped_at < strftime('%Y-%m-%dT%H:%M:%S', 'now', :grace) "
    "AND {prefix}relevance_label = 'uncertain' AND {prefix}platform IN ("
    + ", ".join(f"'{p}'" for p in UNCERTAIN_PURGE_PLATFORMS)
    + ") "
    "AND COALESCE({prefix}relevance_labeled_at, {prefix}scraped_at) "
    "< strftime('%Y-%m-%dT%H:%M:%S', 'now', :grace)"
)

# Dùng chung giữa scheduler của API và scripts/tools/run_now.py (job purge), để một lượt
# chạy tay không chạy chồng lên lượt theo lịch ở tiến trình khác.
_LOCK_KEY = "cinemark_api:cleanup:irrelevant_posts:lock"
# Bài trước, rồi các bảng con (xoá theo thứ tự ngược lại: con trước bài).
_BACKUP_TABLES = (
    ("posts", "id"),
    ("comments", "post_id"),
    ("post_engagement_snapshots", "post_id"),
    ("post_comment_value", "post_id"),
    ("post_visuals", "post_id"),
    # post_transcripts nối với posts qua (platform, external_id), không có post_id - cột None, xem _batch_condition.
    ("post_transcripts", None),
)
# Bảng SQLAlchemy tương ứng từng bảng trong _BACKUP_TABLES - cùng thứ tự.
_BACKUP_TABLE_OBJECTS = {
    "posts": posts_table,
    "comments": comments_table,
    "post_engagement_snapshots": post_engagement_snapshots,
    "post_comment_value": post_comment_value,
    "post_visuals": post_visuals,
    "post_transcripts": post_transcripts,
}
_LOCK_TTL_SECONDS = 2 * 60 * 60


async def _run(sql: str, params: list[Any]) -> list[dict[str, Any]]:
    """Chạy câu đã dựng bằng SQLAlchemy (compile_sql ở _run_stmt) - đây là ngõ duy nhất của module này
    gọi D1, nên timeout và cách báo lỗi giống nhau cho mọi câu.

    Args:
        sql: Câu lệnh SQL cần thực thi.
        params: Các tham số kèm theo.
    """
    from app.clients.databases.d1 import d1_query

    for attempt in range(_RUN_RETRIES + 1):
        rows = await d1_query(sql, params, timeout=60.0)

        if rows is not None:
            return rows

        if attempt < _RUN_RETRIES:
            # D1 quá tải (7429) hoặc timeout: chờ rồi thử lại. Mọi câu ở module này (SELECT, DELETE theo id) đều an toàn khi chạy lại.
            logger.warning("irrelevant_purge_d1_retry", attempt=attempt + 1)
            await asyncio.sleep(_RUN_RETRY_SLEEP_SECONDS * (attempt + 1))
    raise RuntimeError(f"d1 statement failed: {sql[:80]}")


async def _run_stmt(stmt: Any) -> list[dict[str, Any]]:
    """Chạy câu dựng bằng SQLAlchemy (dùng _run để có cùng timeout và cùng cách báo lỗi)."""
    sql, params = compile_sql(stmt)

    return await _run(sql, params)


def _eligible_posts(alias: Any, grace: str) -> Any:
    """Điều kiện "bài đã gắn nhãn not_related đủ lâu" cho bảng posts (alias p). Mốc ân hạn lấy bằng
    strftime('now', ?) - giữ dạng SQL thuần vì đây là điều kiện dùng lại ở nhiều câu."""

    return text(_ELIGIBLE_SQL.format(prefix=f"{alias.name}.")).bindparams(bindparam("grace", value=grace))


def _eligible_uncertain(alias: Any, grace: str) -> Any:
    """Điều kiện nhóm 'uncertain + keyword_match=0' của UNCERTAIN_PURGE_PLATFORMS đã đủ ân hạn (alias p)."""

    return text(_ELIGIBLE_UNCERTAIN_SQL.format(prefix=f"{alias.name}.")).bindparams(bindparam("grace", value=grace))


def _eligible_any(alias: Any, grace: str) -> Any:
    """Hợp hai nhóm (dùng cho câu đếm/EXISTS; câu chọn id tách riêng 2 câu để mỗi câu đi đúng index)."""

    return or_(_eligible_posts(alias, grace), _eligible_uncertain(alias, grace))


def _eligible_ids(grace: str) -> Any:
    """Subquery id của cả hai nhóm bằng UNION - mỗi nhánh dùng index riêng của nó, không quét cả bảng posts."""

    return select(
        union(
            select(posts_table.c.id).where(_eligible_posts(posts_table, grace)),
            select(posts_table.c.id).where(_eligible_uncertain(posts_table, grace)),
        )
        .subquery()
        .c.id
    )


def _count_eligible(grace: str) -> Any:
    """Số bài not_related đủ điều kiện xoá. select_from bắt buộc: điều kiện là text() nên SQLAlchemy không tự suy ra FROM,
    thiếu nó câu thành "SELECT count(*) WHERE posts...." - D1 báo no such column."""

    return select(func.count().label("n")).select_from(posts_table).where(_eligible_posts(posts_table, grace))


def _count_eligible_uncertain(grace: str) -> Any:
    """Số bài uncertain đủ điều kiện xoá, tách theo nền tảng."""

    return (
        select(posts_table.c.platform, func.count().label("n"))
        .select_from(posts_table)
        .where(_eligible_uncertain(posts_table, grace))
        .group_by(posts_table.c.platform)
    )


def _batch_condition(table_name: str, column: str | None, batch: list[str]) -> Any:
    """Điều kiện chọn dòng của bảng con thuộc lô bài `batch`. post_transcripts không có post_id nên nối qua
    (platform, external_id) bằng EXISTS - phải gọi TRƯỚC khi xoá posts."""

    if column is None:
        t = post_transcripts

        return exists(
            select(literal_column("1"))
            .select_from(posts_table)
            .where(
                posts_table.c.platform == t.c.platform,
                posts_table.c.external_id == t.c.external_id,
                posts_table.c.id.in_(json_values(batch)),
            )
        )
    obj = _BACKUP_TABLE_OBJECTS[table_name]

    return obj.c[column].in_(json_values(batch))


async def _children_counts(grace: str) -> dict[str, int]:
    """Số dòng bảng con sẽ bị xoá cùng các bài đủ điều kiện (và số cảnh/nhãn cảnh đang trỏ tới chúng - chỉ để biết, không xoá)."""
    ids = _eligible_ids(grace)
    t = post_transcripts
    out: dict[str, int] = {}

    for name, stmt in (
        (
            "comments",
            select(func.count().label("n")).select_from(comments_table).where(comments_table.c.post_id.in_(ids)),
        ),
        (
            "snapshots",
            select(func.count().label("n"))
            .select_from(post_engagement_snapshots)
            .where(post_engagement_snapshots.c.post_id.in_(ids)),
        ),
        (
            "post_comment_value",
            select(func.count().label("n"))
            .select_from(post_comment_value)
            .where(post_comment_value.c.post_id.in_(ids)),
        ),
        (
            "post_visuals",
            select(func.count().label("n")).select_from(post_visuals).where(post_visuals.c.post_id.in_(ids)),
        ),
        (
            "transcripts",
            select(func.count().label("n"))
            .select_from(t)
            .where(
                exists(
                    select(literal_column("1"))
                    .select_from(posts_table)
                    .where(
                        posts_table.c.platform == t.c.platform,
                        posts_table.c.external_id == t.c.external_id,
                        _eligible_any(posts_table, grace),
                    )
                )
            ),
        ),
        # Không xoá: movie_scenes được job post_visuals viết lại mỗi giờ; movie_scene_labels là nhãn người đặt tay.
        (
            "movie_scenes_pointing",
            select(func.count().label("n")).select_from(movie_scenes).where(movie_scenes.c.rep_post_id.in_(ids)),
        ),
        (
            "movie_scene_labels_pointing",
            select(func.count().label("n"))
            .select_from(movie_scene_labels)
            .where(movie_scene_labels.c.rep_post_id.in_(ids)),
        ),
    ):
        out[name] = (await _run_stmt(stmt))[0]["n"]

    return out


async def _select_candidate_ids(grace: str, limit: int) -> dict[str, tuple[str, str]]:
    """{id: (nhóm, nền tảng)} tối đa `limit` bài. Hai câu riêng, mỗi câu đúng một index, rồi gộp: not_related theo
    idx_posts_not_related_age (partial), uncertain theo idx_posts_keyword_match_scraped_at - không câu nào quét cả bảng posts."""
    p = posts_table
    not_related = await _run_stmt(
        select(p.c.id, p.c.platform).where(_eligible_posts(p, grace)).order_by(p.c.id).limit(limit)
    )
    chosen: dict[str, tuple[str, str]] = {row["id"]: ("not_related", row.get("platform") or "") for row in not_related}
    room = limit - len(chosen)

    if room > 0:
        uncertain = await _run_stmt(
            select(p.c.id, p.c.platform).where(_eligible_uncertain(p, grace)).order_by(p.c.scraped_at).limit(room)
        )

        for row in uncertain:
            chosen.setdefault(row["id"], ("uncertain", row.get("platform") or ""))

    return chosen


def _write_local_backup(directory: Path, backup: dict[str, list[dict[str, Any]]]) -> None:
    """Ghi nối (mỗi lô một member gzip, đọc liền như một file) jsonl.gz mỗi bảng vào thư mục sao lưu cục bộ."""
    directory.mkdir(parents=True, exist_ok=True)

    for table, rows in backup.items():
        if not rows:
            continue
        body = ("\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n").encode()
        with open(directory / f"{table}.jsonl.gz", "ab") as handle:
            handle.write(gzip.compress(body))


async def resolve_cleanup_settings() -> dict[str, Any]:
    """Các tham số dọn dẹp đang có hiệu lực: dòng cleanup_settings lưu trên dashboard cho
    những key nó có, còn lại lấy giá trị dự phòng từ env trong app/core/config/. Luôn
    cùng một dạng, nên chỗ gọi không cần rẽ nhánh."""
    row = await get_cleanup_settings()
    stored = value if isinstance(value := row.get("settings"), dict) else {}
    grace = stored.get("grace_hours")

    return {
        "run_time": str(stored.get("run_time") or settings.irrelevant_post_purge_time),
        "enabled": bool(stored.get("enabled", settings.irrelevant_post_purge_enabled)),
        # Dùng `is None`, không dùng `or`: 0 là giá trị lưu hợp lệ ("xoá ngay").
        "grace_hours": int(grace if grace is not None else settings.irrelevant_post_grace_hours),
        "updated_at": row.get("updated_at"),
    }


async def _dry_run_report(grace: str, grace_value: int) -> dict[str, Any]:
    """Xem trước lượt dọn: đếm bài đủ điều kiện theo nhóm và số dòng bảng con sẽ bị xoá cùng, không xoá gì."""
    not_related = await _run_stmt(_count_eligible(grace))
    uncertain_rows = await _run_stmt(_count_eligible_uncertain(grace))
    uncertain = {row["platform"]: row["n"] for row in uncertain_rows}
    children = await _children_counts(grace)
    result = {
        "dry_run": True,
        "grace_hours": grace_value,
        "posts": not_related[0]["n"] + sum(uncertain.values()),
        "posts_not_related": not_related[0]["n"],
        "posts_uncertain": uncertain,
        "comments": children["comments"],
        "children": children,
    }
    logger.info("irrelevant_purge_dry_run", **result)

    return result


async def _hold_back_named_posts(
    window: list[str], chosen: dict[str, tuple[str, str]], totals: dict[str, Any]
) -> set[str]:
    """Trong lô `window`, bài nhắc tên diễn viên/đạo diễn của chính phim đó thì KHÔNG xoá dù bộ phân loại nói không liên
    quan: chuyển về 'uncertain' (not_related) hoặc đóng dấu lại mốc gắn nhãn (uncertain) rồi cộng vào totals["kept_named"].
    Trả về tập id được giữ lại."""
    p, m = posts_table.alias("p"), movies.alias("m")
    # Nội dung + phim chỉ lấy theo từng lô (không kéo 1500 ký tự x hàng chục nghìn bài trong một câu).
    candidates = await _run_stmt(
        select(
            p.c.id,
            func.substr(p.c.content, 1, 1500).label("content"),
            m.c.title,
            m.c.director,
            m.c.cast.label("cast"),
        )
        .select_from(p.outerjoin(m, m.c.id == p.c.movie_id))
        .where(p.c.id.in_(json_values(window)))
    )
    named = {
        row["id"]
        for row in candidates
        if film_context_reason(row.get("content"), row, allow_title_hashtag=False) in ("cast", "director")
    }

    if not named:
        return named
    named_not_related = [i for i in named if chosen[i][0] == "not_related"]
    named_uncertain = [i for i in named if chosen[i][0] == "uncertain"]

    if named_not_related:
        # Chuyển về 'uncertain' (vẫn ẩn, gán lại được) để không bị chọn lại mỗi đêm.
        await _run_stmt(
            update(posts_table)
            .where(posts_table.c.id.in_(json_values(named_not_related)))
            .values(relevance_label="uncertain", keyword_match=0)
        )

    if named_uncertain:
        # Đã là uncertain: đóng dấu lại mốc gắn nhãn để bị coi là mới, hết ân hạn mới xét lại (khỏi chọn lại mỗi đêm).
        await _run_stmt(
            update(posts_table)
            .where(posts_table.c.id.in_(json_values(named_uncertain)))
            .values(relevance_labeled_at=datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S"))
        )
    totals["kept_named"] += len(named)

    return named


async def _back_up_batch(
    batch: list[str], run_key: str, batch_number: int, local_dir: Path | None, deleted_ids: list[str]
) -> dict[str, list[dict[str, Any]]]:
    """Sao lưu lô lên R2 (và thư mục cục bộ nếu có) TRƯỚC khi xoá: bài + mọi bảng con, mỗi bảng một file jsonl.gz.
    Trả về các dòng đã sao lưu theo bảng."""
    backup: dict[str, list[dict[str, Any]]] = {}

    for table, column in _BACKUP_TABLES:
        table_object = _BACKUP_TABLE_OBJECTS[table]
        backup[table] = await _run_stmt(
            select(literal_column("*")).select_from(table_object).where(_batch_condition(table, column, batch))
        )

        if lake_configured():
            body = gzip.compress("\n".join(json.dumps(r, ensure_ascii=False) for r in backup[table]).encode())
            await put_object(f"{run_key}/{batch_number:03d}-{table}.jsonl.gz", body)

    if local_dir is not None:
        _write_local_backup(local_dir, backup)
        deleted_ids.extend(batch)
        (local_dir / "ids.json").write_text(json.dumps(deleted_ids))

    return backup


async def _delete_batch(batch: list[str], totals: dict[str, Any]) -> None:
    """Xoá lô: bảng con trước, posts sau cùng (transcripts nối qua posts nên cũng phải xoá trước posts), cộng số dòng vào totals."""

    for table, column in reversed(_BACKUP_TABLES[1:]):
        table_object = _BACKUP_TABLE_OBJECTS[table]
        deleted = len(
            await _run_stmt(
                delete(table_object)
                .where(_batch_condition(table, column, batch))
                .returning(literal_column("1").label("x"))
            )
        )

        if table == "comments":
            totals["comments"] += deleted
        elif table == "post_engagement_snapshots":
            totals["snapshots"] += deleted
        elif table == "post_transcripts":
            totals["transcripts"] += deleted
    totals["posts"] += len(
        await _run_stmt(delete(posts_table).where(posts_table.c.id.in_(json_values(batch))).returning(posts_table.c.id))
    )
    totals["batches"] += 1


def _count_deleted_groups(batch: list[str], chosen: dict[str, tuple[str, str]], totals: dict[str, Any]) -> None:
    """Cộng số bài đã xoá của lô vào totals["by_group"] (not_related một số, uncertain theo nền tảng)."""

    for post_id in batch:
        group, platform = chosen[post_id]

        if group == "not_related":
            totals["by_group"]["not_related"] += 1
        else:
            totals["by_group"]["uncertain"][platform] = totals["by_group"]["uncertain"].get(platform, 0) + 1


async def purge_irrelevant_posts(
    *,
    dry_run: bool = False,
    grace_hours: int | None = None,
    max_batches: int | None = None,
    backup_dir: str | None = None,
    batch_pause: float | None = None,
) -> dict[str, Any]:
    """Một lượt dọn. grace_hours mặc định lấy giá trị dự phòng từ env - những chỗ gọi cần
    tôn trọng dashboard (scheduler, nút Run-now, script) thì đi qua run_purge, nơi lấy
    giá trị đã lưu. max_batches (mặc định MAX_BATCHES) cho phép lượt chạy tay xoá nhiều lô hơn;
    backup_dir ghi thêm bản sao jsonl.gz cục bộ (ngoài R2) kèm ids.json."""
    grace_value = max(0, grace_hours if grace_hours is not None else settings.irrelevant_post_grace_hours)
    grace = f"-{grace_value} hours"

    if dry_run:
        return await _dry_run_report(grace, grace_value)

    limit = BATCH_SIZE * (max_batches if max_batches is not None else MAX_BATCHES)
    pause = BATCH_PAUSE_SECONDS if batch_pause is None else batch_pause
    chosen = await _select_candidate_ids(grace, limit)
    all_ids = list(chosen)

    if all_ids and not lake_configured() and not backup_dir:
        # Không có chỗ sao lưu thì không xoá - dữ liệu xoá khỏi D1 là mất hẳn.
        raise RuntimeError("purge needs the R2 lake configured for backups")

    local_dir = Path(backup_dir).expanduser() if backup_dir else None
    run_key = f"backups/purge/{datetime.now(UTC):%Y-%m-%d}/{uuid.uuid4().hex[:8]}"
    totals: dict[str, Any] = {
        "posts": 0,
        "comments": 0,
        "snapshots": 0,
        "transcripts": 0,
        "batches": 0,
        "kept_named": 0,
        "by_group": {"not_related": 0, "uncertain": {}},
    }
    deleted_ids: list[str] = []

    for start in range(0, len(all_ids), BATCH_SIZE):
        window = all_ids[start : start + BATCH_SIZE]
        named = await _hold_back_named_posts(window, chosen, totals)
        batch = [i for i in window if i not in named]

        if not batch:
            continue

        backup = await _back_up_batch(batch, run_key, totals["batches"], local_dir, deleted_ids)
        await _delete_batch(batch, totals)
        _count_deleted_groups(batch, chosen, totals)
        # Trừ đúng phần đã xoá khỏi bảng thống kê ngày (trước 30/10/2026 là dựng lại toàn bộ - quét 2 triệu bình luận).
        try:
            await subtract_deleted(backup["posts"], backup["comments"])
        except Exception as exc:  # noqa: BLE001 - dữ liệu đã xoá; số thống kê lệch chỉ được báo
            logger.error("irrelevant_purge_stats_subtract_failed", error=exc)

        if pause > 0:
            await asyncio.sleep(pause)

    if totals["posts"]:
        totals["backup"] = run_key if lake_configured() else None

        if local_dir is not None:
            totals["backup_dir"] = str(local_dir)

    backlog = await _run_stmt(_count_eligible(grace))
    backlog_uncertain = await _run_stmt(_count_eligible_uncertain(grace))
    totals["remaining_posts"] = backlog[0]["n"] + sum(row["n"] for row in backlog_uncertain)
    totals["grace_hours"] = grace_value
    logger.info("irrelevant_purge_done", telegram=True, **totals)

    return totals


async def run_purge(
    *, triggered_by: str, max_batches: int | None = None, backup_dir: str | None = None
) -> dict[str, Any] | None:
    """Chạy trọn một lượt dọn theo đúng cách scheduler, nút Run-now trên dashboard và script
    chạy tay đều làm: lấy khoá liên tiến trình, lấy grace_hours của dashboard, ghi lượt
    chạy vào cleanup_run_history. Trả về bản tổng kết, hoặc None khi đang có lượt khác
    giữ khoá. Lỗi được ghi vào dòng lịch sử rồi raise lại."""
    redis = get_redis_client()
    token = uuid.uuid4().hex

    if not await redis.set(_LOCK_KEY, token, nx=True, ex=_LOCK_TTL_SECONDS):
        logger.warning("irrelevant_purge_already_running", triggered_by=triggered_by)

        return None
    run_id: int | None = None

    try:
        cfg = await resolve_cleanup_settings()
        run_id = await record_cleanup_run_start(dry_run=False, triggered_by=triggered_by)
        summary = await purge_irrelevant_posts(
            grace_hours=cfg["grace_hours"], max_batches=max_batches, backup_dir=backup_dir
        )
        await record_cleanup_run_finish(run_id, summary=summary)

        return summary
    except Exception as exc:
        if run_id is not None:
            try:
                await record_cleanup_run_finish(run_id, summary={}, error=str(exc))
            except Exception as history_exc:  # noqa: BLE001 - không được che mất lỗi gốc
                # Không được che mất lỗi gốc.
                logger.error("irrelevant_purge_history_write_failed", error=history_exc)
        raise
    finally:
        if await redis.get(_LOCK_KEY) == token:
            await redis.delete(_LOCK_KEY)

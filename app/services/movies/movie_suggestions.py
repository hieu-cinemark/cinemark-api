"""Job hằng ngày: lấy phim có lịch chiếu tại Việt Nam từ TMDB, lưu thành gợi ý (movie_suggestions) và tự điền các trường còn
trống của phim đang theo dõi.

Luồng một lượt (`run_once`):
1. Lịch chiếu TMDB (discover, region VN) trong [hôm nay - past_days, hôm nay + future_days].
2. Phim mới hoặc dữ liệu TMDB đã quá 7 ngày thì gọi chi tiết (đạo diễn, diễn viên, độ tuổi, trailer...), tối đa `tmdb_cap`
   phim mỗi lượt; phim còn lại giữ dữ liệu chi tiết cũ trong D1.
3. Ghép với phim đang theo dõi theo tên (tên chính / tên khác, không phân biệt hoa thường; nhiều phim trùng thì lấy ngày
   chiếu gần nhất): điền trường trống, ghi chỗ lệch vào conflicts_json. KHÔNG ghi đè giá trị có sẵn.
4. Upsert gợi ý; trạng thái dismissed / followed không bao giờ bị đổi lại.

Nhà phát hành luôn để trống: TMDB không có nhà phát hành tại Việt Nam, không đoán.
"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta
from typing import Any

from app.clients.connectors import tmdb
from app.core.config import settings
from app.core.logging import get_logger
from app.core.time import today_vn
from app.repositories.d1.movies import suggestions as repo
from app.services.movies import suggestion_fields as fields
from app.services.movies import tracked_match

logger = get_logger(__name__)

TMDB_REFRESH_DAYS = 7
STATUS_PENDING = "pending"
STATUS_FOLLOWED = "followed"
STATUS_DISMISSED = "dismissed"
KEEP_STATUSES = (STATUS_FOLLOWED, STATUS_DISMISSED)


def _parse_moment(value: Any) -> datetime | None:
    if not value:
        return None

    try:
        moment = datetime.fromisoformat(str(value))
    except ValueError:
        return None

    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)

    return moment


def needs_detail(existing: dict[str, Any] | None, now: datetime) -> bool:
    """Có cần gọi chi tiết TMDB không: dòng mới, chưa từng đồng bộ, hoặc lần đồng bộ cuối đã quá TMDB_REFRESH_DAYS ngày.

    Args:
        existing: Dòng gợi ý đã có trong D1 (None nếu chưa có).
        now: Thời điểm hiện tại (UTC).
    """

    if existing is None:
        return True
    synced = _parse_moment(existing.get("tmdb_synced_at"))

    if synced is None:
        return True

    return now - synced > timedelta(days=TMDB_REFRESH_DAYS)


def _overlay(target: dict[str, Any], source: dict[str, Any]) -> None:
    """Chép các giá trị khác None từ source sang target (giá trị None không xoá dữ liệu đã có)."""

    for key, value in source.items():
        if value is not None:
            target[key] = value


def build_row(
    item: dict[str, Any],
    existing: dict[str, Any] | None,
    detail: dict[str, Any] | None,
    detail_fetched: bool,
    now_text: str,
) -> dict[str, Any]:
    """Dòng gợi ý từ một phim của lịch chiếu: dữ liệu cũ trong D1, đè bằng lịch chiếu, đè bằng chi tiết TMDB (nếu vừa lấy).

    Args:
        item: Một phim trong kết quả lịch chiếu TMDB.
        existing: Dòng đã có trong D1 (None nếu chưa có).
        detail: Chi tiết TMDB vừa lấy (None nếu không lấy hoặc TMDB không có).
        detail_fetched: Đã gọi chi tiết lượt này (kể cả khi TMDB trả rỗng) - đặt lại mốc tmdb_synced_at.
        now_text: Thời điểm hiện tại dạng ISO.
    """

    tmdb_id = int(item["id"])
    row: dict[str, Any] = {column: None for column in repo.UPSERT_COLUMNS}

    if existing is not None:
        for column in repo.UPSERT_COLUMNS:
            row[column] = existing.get(column)
    _overlay(row, fields.base_fields(item))

    if detail is not None:
        _overlay(row, fields.detail_fields(detail))

    if detail_fetched:
        row["tmdb_synced_at"] = now_text
    row["id"] = f"tmdb:{tmdb_id}"
    row["source"] = fields.SOURCE
    row["source_id"] = str(tmdb_id)
    row["tmdb_id"] = tmdb_id
    row["title_key"] = fields.title_key(row["title"])
    row["first_seen_at"] = existing["first_seen_at"] if existing is not None else now_text
    row["updated_at"] = now_text

    if row["status"] is None:
        row["status"] = STATUS_PENDING

    return row


def decide_status(current: str | None, movie_id: str | None) -> str:
    """Trạng thái mới: dismissed / followed giữ nguyên; pending thì thành followed khi đã ghép được phim đang theo dõi.

    Args:
        current: Trạng thái đang lưu (None nếu dòng mới).
        movie_id: Phim đang theo dõi đã ghép (None nếu chưa).
    """

    if current in KEEP_STATUSES:
        return str(current)

    if movie_id is not None:
        return STATUS_FOLLOWED

    return STATUS_PENDING


def _apply_match(row: dict[str, Any], movie: dict[str, Any] | None) -> dict[str, Any]:
    """Đặt movie_id, conflicts_json, status trên `row` theo phim đã ghép (None = không ghép được).

    Returns:
        Các cột movies cần điền ({} nếu không ghép hoặc không có gì để điền).
    """

    if movie is None:
        row["status"] = decide_status(row.get("status"), row.get("movie_id"))

        return {}
    fill = tracked_match.plan_fill(movie, row)
    conflicts = tracked_match.plan_conflicts(movie, row)
    row["movie_id"] = movie["id"]

    if conflicts:
        row["conflicts_json"] = json.dumps(conflicts, ensure_ascii=False)
    else:
        row["conflicts_json"] = None
    row["status"] = decide_status(row.get("status"), movie["id"])

    return fill


def row_changed(existing: dict[str, Any] | None, row: dict[str, Any]) -> bool:
    """Dòng mới có khác dòng đang lưu không (so mọi cột job ghi, trừ updated_at). Giống hệt thì không cần ghi lại D1.

    Args:
        existing: Dòng đang lưu (None nếu chưa có).
        row: Dòng job vừa dựng.
    """

    if existing is None:
        return True

    for column in repo.UPSERT_COLUMNS:
        if column == "updated_at":
            continue

        if existing.get(column) != row.get(column):
            return True

    return False


async def _collect_rows(
    items: list[dict[str, Any]], existing_rows: dict[str, dict[str, Any]], now: datetime
) -> tuple[list[dict[str, Any]], int, int]:
    """Dựng dòng gợi ý cho từng phim của lịch chiếu, gọi chi tiết TMDB trong giới hạn `tmdb_cap`.

    Returns:
        (các dòng, số lần gọi chi tiết, số phim lỗi).
    """

    now_text = now.isoformat()
    detail_budget = settings.movie_suggestions_tmdb_cap
    rows: list[dict[str, Any]] = []
    detail_calls = 0
    failed = 0

    for entry in items:
        row_id = f"tmdb:{entry['id']}"

        try:
            existing = existing_rows.get(row_id)
            detail = None
            detail_fetched = False

            if detail_budget > 0 and needs_detail(existing, now):
                detail_budget -= 1
                detail_calls += 1

                try:
                    detail = await tmdb.movie_brief(int(entry["id"]))
                    detail_fetched = True
                except Exception as exc:  # noqa: BLE001 - một phim lỗi TMDB không chặn các phim khác
                    logger.warning("movie_suggestions_tmdb_failed", tmdb_id=entry["id"], error=exc)
            rows.append(build_row(entry, existing, detail, detail_fetched, now_text))
        except Exception as exc:  # noqa: BLE001 - một phim lỗi không chặn các phim khác
            failed += 1
            logger.error("movie_suggestions_movie_failed", suggestion_id=row_id, error=exc)

    return rows, detail_calls, failed


async def run_once(*, dry_run: bool = False, limit: int | None = None, today: date | None = None) -> dict[str, Any]:
    """Chạy một lượt. `dry_run`: vẫn gọi TMDB và đọc D1 nhưng không ghi gì (không upsert, không điền phim).

    Args:
        dry_run: True thì không ghi D1.
        limit: Chỉ xử lý N phim đầu của lịch chiếu (chạy thử).
        today: Ngày hôm nay (giờ VN), mặc định lấy giờ hiện tại.

    Returns:
        Tóm tắt: số phim, số lần gọi chi tiết, số phim điền, và `items` (từng phim: id, tên, ngày, phim khớp, trường điền,
        chỗ lệch).
    """

    first_day = today or today_vn()
    start = first_day - timedelta(days=settings.movie_suggestions_past_days)
    end = first_day + timedelta(days=settings.movie_suggestions_future_days)
    calendar = await tmdb.release_calendar(
        start, end, region=fields.VN_REGION, max_pages=settings.movie_suggestions_max_pages
    )
    items: list[dict[str, Any]] = []

    for entry in calendar:
        day = fields.parse_day(entry.get("release_date"))

        if day is None or not isinstance(entry.get("id"), int):
            continue

        if day < start.isoformat() or day > end.isoformat():
            continue
        items.append(entry)

    if limit is not None:
        items = items[: max(0, limit)]
    ids = [f"tmdb:{entry['id']}" for entry in items]
    existing_rows = await repo.load_existing(ids)
    tracked = await repo.load_tracked_movies()
    now = datetime.now(UTC)
    rows, detail_calls, failed = await _collect_rows(items, existing_rows, now)
    matches = tracked_match.match_run(rows, tracked)
    to_write: list[dict[str, Any]] = []
    report_items: list[dict[str, Any]] = []
    filled_movies = 0

    for row in rows:
        row_id = row["id"]

        try:
            movie = matches.get(row_id)
            fill = _apply_match(row, movie)
            filled_fields: list[str] = []

            if movie is not None and fill:
                if dry_run:
                    filled_fields = sorted(fill)
                else:
                    changed = await repo.fill_movie(movie["id"], fill)
                    filled_fields = sorted(changed or [])

                if filled_fields:
                    filled_movies += 1

                    for name in filled_fields:
                        movie[name] = fill[name]
                    logger.info(
                        "movie_suggestions_filled",
                        movie_id=movie["id"],
                        suggestion_id=row_id,
                        fields=filled_fields,
                        dry_run=dry_run,
                    )

            if row_changed(existing_rows.get(row_id), row):
                to_write.append(row)
            report_items.append(
                {
                    "id": row_id,
                    "title": row["title"],
                    "release_date": row["release_date"],
                    "status": row["status"],
                    "movie_id": row["movie_id"],
                    "filled": filled_fields,
                    "conflicts": row["conflicts_json"],
                }
            )
        except Exception as exc:  # noqa: BLE001 - một phim lỗi không chặn các phim khác
            failed += 1
            logger.error("movie_suggestions_movie_failed", suggestion_id=row_id, error=exc)
    written = False

    if to_write and not dry_run:
        written = await repo.upsert_suggestions(to_write)

    summary = {
        "dry_run": dry_run,
        "calendar_total": len(calendar),
        "processed": len(rows),
        "failed": failed,
        "detail_calls": detail_calls,
        "filled_movies": filled_movies,
        "rows_written": len(to_write),
        "written": written,
        "items": report_items,
    }
    logger.info(
        "movie_suggestions_finished",
        dry_run=dry_run,
        calendar_total=len(calendar),
        processed=len(rows),
        failed=failed,
        detail_calls=detail_calls,
        filled_movies=filled_movies,
        rows_written=len(to_write),
        written=written,
    )

    return summary

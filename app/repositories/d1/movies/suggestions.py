"""Gợi ý phim sắp chiếu (bảng movie_suggestions của D1 scraper) và các thao tác job gợi ý cần trên bảng movies."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import case, func, or_, select, true, update
from sqlalchemy.dialects.sqlite import insert

from app.repositories.d1.sql import d1_exec, json_rows, json_values
from app.repositories.d1.tables import movie_suggestions, movies

# Trạng thái người dùng đã chọn: job không bao giờ đổi lại.
PROTECTED_STATUSES = ("dismissed", "followed")

# Một câu INSERT ... SELECT json_each gửi MỘT tham số JSON; D1 giới hạn khoảng 100KB mỗi tham số nên chia lô theo kích thước.
MAX_JSON_BYTES = 60_000

# Cột job ghi mỗi lượt (id và first_seen_at chỉ ghi lúc tạo dòng, không bao giờ cập nhật).
UPSERT_COLUMNS = (
    "source",
    "source_id",
    "title",
    "original_title",
    "title_key",
    "release_date",
    "distributor",
    "country",
    "origin",
    "age_rating",
    "duration_min",
    "genre",
    "director",
    "cast_json",
    "description",
    "poster_url",
    "trailer_url",
    "imdb_id",
    "tmdb_id",
    "tmdb_synced_at",
    "movie_id",
    "status",
    "conflicts_json",
    "updated_at",
)


async def load_existing(ids: list[str]) -> dict[str, dict[str, Any]]:
    """Các dòng gợi ý đã có theo danh sách id: {id: dòng}. D1 lỗi thì ném RuntimeError (không được coi như "chưa có dòng nào",
    vì khi đó job sẽ ghi đè trạng thái dismissed / followed).

    Args:
        ids: Mã gợi ý cần đọc.
    """

    if not ids:
        return {}
    rows = await d1_exec(select(movie_suggestions).where(movie_suggestions.c.id.in_(json_values(ids))))

    if rows is None:
        raise RuntimeError("Could not read movie_suggestions from D1")
    found: dict[str, dict[str, Any]] = {}

    for row in rows:
        found[row["id"]] = row

    return found


async def load_tracked_movies() -> list[dict[str, Any]]:
    """Mọi phim đang theo dõi (enabled = 1) với đủ cột. D1 lỗi thì ném RuntimeError."""

    rows = await d1_exec(select(movies).where(movies.c.enabled == 1))

    if rows is None:
        raise RuntimeError("Could not read movies from D1")

    return rows


def _json_batches(rows: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    """Chia các dòng thành lô sao cho JSON của mỗi lô không quá MAX_JSON_BYTES (mỗi lô có ít nhất một dòng)."""

    batches: list[list[dict[str, Any]]] = []
    current: list[dict[str, Any]] = []
    size = 0

    for row in rows:
        row_size = len(json.dumps(row, ensure_ascii=False).encode("utf-8"))

        if current and size + row_size > MAX_JSON_BYTES:
            batches.append(current)
            current = []
            size = 0
        current.append(row)
        size += row_size

    if current:
        batches.append(current)

    return batches


def build_upsert(rows: list[dict[str, Any]]) -> Any:
    """Câu INSERT ... SELECT json_each ... ON CONFLICT(id) DO UPDATE cho một lô dòng gợi ý.

    - `first_seen_at` và `id` không nằm trong SET: dòng đã có giữ nguyên.
    - `status` do người dùng chọn (dismissed / followed) thì giữ nguyên dù job đọc trạng thái cũ từ vài phút trước.
    - `movie_id` mới rỗng thì giữ giá trị đang lưu.

    Args:
        rows: Các dòng đầy đủ cột (id, UPSERT_COLUMNS, first_seen_at).
    """

    table = movie_suggestions
    src = json_rows(rows)
    field = src.c.value.op("->>")
    columns = ["id", *UPSERT_COLUMNS, "first_seen_at"]
    stmt = insert(table).from_select(columns, select(*[field(column) for column in columns]).where(true()))
    new = stmt.excluded
    set_: dict[str, Any] = {}

    for column in UPSERT_COLUMNS:
        set_[column] = new[column]
    set_["status"] = case((table.c.status.in_(PROTECTED_STATUSES), table.c.status), else_=new.status)
    set_["movie_id"] = func.coalesce(new.movie_id, table.c.movie_id)

    return stmt.on_conflict_do_update(index_elements=[table.c.id], set_=set_)


async def upsert_suggestions(rows: list[dict[str, Any]]) -> bool:
    """Ghi (thêm hoặc cập nhật theo id) các dòng gợi ý, vài câu mỗi lượt (xem `build_upsert`). Trả False nếu có lô ghi lỗi.

    Args:
        rows: Các dòng đầy đủ cột.
    """

    ok = True

    for batch in _json_batches(rows):
        result = await d1_exec(build_upsert(batch), timeout=60.0)

        if result is None:
            ok = False

    return ok


def _empty_condition(column_name: str) -> Any:
    """Điều kiện "cột đang trống": NULL, toàn khoảng trắng, và với `cast` còn tính "[]" (cinemark lưu danh sách rỗng như vậy)."""

    column = movies.c[column_name]
    conditions = [column.is_(None), func.trim(column) == ""]

    if column_name == "cast":
        conditions.append(func.trim(column) == "[]")

    return or_(*conditions)


def build_fill(movie_id: str, values: dict[str, Any], now: str) -> Any:
    """UPDATE từng cột `SET cột = CASE WHEN <trống> THEN ? ELSE cột END` chỉ theo id: cột người dùng vừa điền tay giữa chừng
    vẫn giữ nguyên, các cột còn trống vẫn được điền.

    Args:
        movie_id: Mã phim.
        values: {cột của movies: giá trị} cần điền.
        now: Thời điểm ISO ghi vào updated_at.
    """

    sets: dict[str, Any] = {}

    for column_name, value in values.items():
        column = movies.c[column_name]
        sets[column_name] = case((_empty_condition(column_name), value), else_=column)
    sets["updated_at"] = now

    return update(movies).where(movies.c.id == movie_id).values(**sets)


async def fill_movie(movie_id: str, values: dict[str, Any]) -> list[str] | None:
    """Điền các cột còn trống của một phim, không bao giờ đè giá trị có sẵn. Sau khi ghi đọc lại để biết cột nào thực sự do job
    điền (giá trị đang lưu bằng giá trị gợi ý). Trả danh sách cột đã điền ([] nếu không cột nào), None nếu D1 lỗi.

    Args:
        movie_id: Mã phim.
        values: {cột của movies: giá trị} cần điền.
    """

    if not values:
        return []
    now = datetime.now(tz=UTC).isoformat()
    result = await d1_exec(build_fill(movie_id, values, now))

    if result is None:
        return None
    rows = await d1_exec(select(*[movies.c[name] for name in values]).where(movies.c.id == movie_id))

    if rows is None or not rows:
        return None
    stored = rows[0]
    changed: list[str] = []

    for column_name, value in values.items():
        if stored.get(column_name) == value:
            changed.append(column_name)

    return changed

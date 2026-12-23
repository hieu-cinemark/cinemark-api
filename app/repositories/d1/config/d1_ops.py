"""Bản D1 của nhóm bảng vận hành: filter_keywords, crawl_schedules, comment_crawl_schedules, cleanup_settings, cleanup_run_history,
discovery_settings, omar_api_settings. Cùng cách làm với d1_store.py (SQLAlchemy Core -> d1_exec database="config"), hàm trả kiểu
dữ liệu Python (bool, dict, date, datetime)."""

from __future__ import annotations

import json
from datetime import date
from typing import Any

from sqlalchemy import delete, select, update
from sqlalchemy.dialects.sqlite import insert

from app.core.errors import ConflictError, NotFoundError
from app.repositories.d1.config.d1_store import _json, _now, _run, to_datetime
from app.repositories.d1.tables import (
    cleanup_run_history,
    cleanup_settings,
    comment_crawl_schedules,
    crawl_schedules,
    discovery_settings,
    external_api_keys,
    filter_keywords,
    omar_api_settings,
)


def _day(value: Any) -> date | None:
    return date.fromisoformat(str(value)[:10]) if value else None


# filter_keywords

_FK = filter_keywords.c


def _keyword_row(row: dict[str, Any]) -> dict[str, Any]:
    return {
        **row,
        "enabled": bool(row["enabled"]),
        "created_at": to_datetime(row["created_at"]),
        "updated_at": to_datetime(row["updated_at"]),
    }


async def list_filter_keywords(category: str | None = None) -> list[dict[str, Any]]:
    """Liệt kê `filter_keywords`."""
    stmt = (
        select(*_FK).where(_FK.category == category).order_by(_FK.id)
        if category
        else select(*_FK).order_by(_FK.category, _FK.id)
    )

    return [_keyword_row(r) for r in await _run(stmt)]


async def create_filter_keyword(fields: dict[str, Any]) -> dict[str, Any]:
    """Tạo `filter_keyword`.

    Args:
        fields: Các trường dữ liệu kèm theo.
    """
    category, keyword = fields.get("category"), fields.get("keyword")

    if await _run(select(_FK.id).where(_FK.category == category, _FK.keyword == keyword)):
        raise ConflictError(
            f"A {category} keyword {keyword!r} already exists",
            error_code="filter_keyword_duplicate",
            params={"category": category, "keyword": keyword},
        )
    now = _now()
    values = {
        **{k: fields[k] for k in ("keyword", "category", "enabled") if k in fields},
        "created_at": now,
        "updated_at": now,
    }

    if "enabled" in values:
        values["enabled"] = int(bool(values["enabled"]))
    rows = await _run(insert(filter_keywords).values(**values).returning(*_FK))

    return _keyword_row(rows[0])


async def update_filter_keyword(keyword_id: int, fields: dict[str, Any]) -> dict[str, Any]:
    """Cập nhật `filter_keyword`.

    Args:
        keyword_id: Mã định danh từ khoá.
        fields: Các trường dữ liệu kèm theo.
    """
    values = {k: fields[k] for k in ("keyword", "category", "enabled") if k in fields}

    if not values:
        raise NotFoundError("No fields to update", error_code="no_fields_to_update")
    current = await _run(select(_FK.category, _FK.keyword).where(_FK.id == keyword_id))

    if not current:
        raise NotFoundError(
            f"Filter keyword {keyword_id} not found",
            error_code="filter_keyword_not_found",
            params={"keyword_id": keyword_id},
        )
    category, keyword = values.get("category", current[0]["category"]), values.get("keyword", current[0]["keyword"])
    clash = await _run(select(_FK.id).where(_FK.category == category, _FK.keyword == keyword, _FK.id != keyword_id))

    if clash:
        raise ConflictError(
            "A keyword with that category/text already exists", error_code="filter_keyword_duplicate_pair"
        )

    if "enabled" in values:
        values["enabled"] = int(bool(values["enabled"]))
    rows = await _run(
        update(filter_keywords).where(_FK.id == keyword_id).values(**values, updated_at=_now()).returning(*_FK)
    )

    return _keyword_row(rows[0])


async def delete_filter_keyword(keyword_id: int) -> None:
    """Xoá `filter_keyword`.

    Args:
        keyword_id: Mã định danh từ khoá.
    """
    if not await _run(delete(filter_keywords).where(_FK.id == keyword_id).returning(_FK.id)):
        raise NotFoundError(
            f"Filter keyword {keyword_id} not found",
            error_code="filter_keyword_not_found",
            params={"keyword_id": keyword_id},
        )


# crawl_schedules

_CS = crawl_schedules.c
_CS_COLUMNS = (
    _CS.platform,
    _CS.run_time,
    _CS.enabled,
    _CS.last_triggered_date,
    _CS.nurture_before,
    _CS.nurture_after,
    _CS.updated_at,
)


def _crawl_schedule_row(row: dict[str, Any]) -> dict[str, Any]:
    """Thu thập `schedule_row`.

    Args:
        row: Một bản ghi nguồn.
    """
    return {
        **row,
        "enabled": bool(row["enabled"]),
        "nurture_before": bool(row["nurture_before"]),
        "nurture_after": bool(row["nurture_after"]),
        "last_triggered_date": _day(row["last_triggered_date"]),
        "updated_at": to_datetime(row["updated_at"]),
    }


async def list_crawl_schedules() -> list[dict[str, Any]]:
    """Liệt kê `crawl_schedules`."""
    return [_crawl_schedule_row(r) for r in await _run(select(*_CS_COLUMNS).order_by(_CS.platform))]


async def ensure_default_crawl_schedules(platforms: set[str]) -> None:
    """Gọi một lần lúc khởi động (app/main.py) cho mọi nền tảng đã đăng ký: nền tảng không có dòng ở đây sẽ không bao giờ xuất hiện
    trong vòng lặp của scheduler và không bao giờ chạy, mà không có gì báo ra lỗ hổng đó. Chỉ tạo dòng còn thiếu (mặc định 07:00,
    bật); nền tảng người vận hành đã cấu hình hay cố ý tắt không bị đụng tới."""
    for platform in platforms:
        await _run(
            insert(crawl_schedules)
            .values(platform=platform, updated_at=_now())
            .on_conflict_do_nothing(index_elements=["platform"])
        )


async def upsert_crawl_schedule(
    platform: str, *, run_time: str, enabled: bool, nurture_before: bool = False, nurture_after: bool = False
) -> dict[str, Any]:
    """Lần ghi phía dashboard: dashboard không cần biết dòng của nền tảng đã có hay chưa."""
    now = _now()
    stmt = insert(crawl_schedules).values(
        platform=platform,
        run_time=run_time,
        enabled=int(enabled),
        nurture_before=int(nurture_before),
        nurture_after=int(nurture_after),
        updated_at=now,
    )
    stmt = stmt.on_conflict_do_update(
        index_elements=["platform"],
        set_={name: stmt.excluded[name] for name in ("run_time", "enabled", "nurture_before", "nurture_after")}
        | {"updated_at": now},
    ).returning(*_CS_COLUMNS)

    return _crawl_schedule_row((await _run(stmt))[0])


async def mark_crawl_schedule_triggered(platform: str, triggered_date: str) -> None:
    """Ghi chống chạy lặp của chính scheduler (cột last_triggered_date); không dành cho người dùng."""
    await _run(update(crawl_schedules).where(_CS.platform == platform).values(last_triggered_date=str(triggered_date)))


# comment_crawl_schedules

_CC = comment_crawl_schedules.c
_CC_COLUMNS = (_CC.platform, _CC.run_time, _CC.enabled, _CC.top_n, _CC.last_triggered_date, _CC.updated_at)


def _comment_schedule_row(row: dict[str, Any]) -> dict[str, Any]:
    return {
        **row,
        "enabled": bool(row["enabled"]),
        # Chuỗi ISO đầy đủ (giờ VN, đến phút) giữ nguyên; giá trị cũ chỉ có ngày vẫn parse được thành datetime.
        "last_triggered_date": row["last_triggered_date"] or None,
        "updated_at": to_datetime(row["updated_at"]),
    }


async def list_comment_crawl_schedules() -> list[dict[str, Any]]:
    """Liệt kê `comment_crawl_schedules`."""
    return [_comment_schedule_row(r) for r in await _run(select(*_CC_COLUMNS).order_by(_CC.platform))]


async def ensure_default_comment_crawl_schedules(platforms: set[str]) -> None:
    """Bổ sung lịch mặc định cho các lượt thu thập bình luận còn thiếu lịch."""
    for platform in platforms:
        await _run(
            insert(comment_crawl_schedules)
            .values(platform=platform, updated_at=_now())
            .on_conflict_do_nothing(index_elements=["platform"])
        )


async def mark_comment_crawl_schedule_triggered(platform: str, triggered_at: str) -> None:
    """Đánh dấu `comment_crawl_schedule_triggered`."""
    await _run(
        update(comment_crawl_schedules)
        .where(_CC.platform == platform)
        .values(last_triggered_date=str(triggered_at), updated_at=_now())
    )


async def upsert_comment_crawl_schedule(platform: str, *, run_time: str, enabled: bool, top_n: int) -> dict[str, Any]:
    """Thêm mới hoặc cập nhật `comment_crawl_schedule`."""
    now = _now()
    stmt = insert(comment_crawl_schedules).values(
        platform=platform, run_time=run_time, enabled=int(enabled), top_n=top_n, updated_at=now
    )
    stmt = stmt.on_conflict_do_update(
        index_elements=["platform"],
        set_={name: stmt.excluded[name] for name in ("run_time", "enabled", "top_n")} | {"updated_at": now},
    ).returning(*_CC_COLUMNS)

    return _comment_schedule_row((await _run(stmt))[0])


# cleanup


async def get_cleanup_settings() -> dict[str, Any]:
    """{"settings": {...chỉ các key đã lưu...}, "updated_at": ...} - việc trộn lên giá trị mặc định là việc của schema."""
    rows = await _run(
        select(cleanup_settings.c.settings, cleanup_settings.c.updated_at).where(cleanup_settings.c.id == 1)
    )

    if not rows:
        return {"settings": {}, "updated_at": None}

    return {"settings": _json(rows[0]["settings"]), "updated_at": to_datetime(rows[0]["updated_at"])}


async def upsert_cleanup_settings(values: dict[str, Any]) -> dict[str, Any]:
    """Chỉ ghi các khoá có giá trị - khoá thiếu giữ giá trị đã lưu (cập nhật một phần)."""
    merged: dict[str, Any] = dict((await get_cleanup_settings())["settings"])
    merged.update({k: v for k, v in values.items() if v is not None})
    now = _now()
    stmt = insert(cleanup_settings).values(id=1, settings=json.dumps(merged, ensure_ascii=False), updated_at=now)
    stmt = stmt.on_conflict_do_update(
        index_elements=["id"], set_={"settings": stmt.excluded.settings, "updated_at": now}
    ).returning(cleanup_settings.c.settings, cleanup_settings.c.updated_at)
    row = (await _run(stmt))[0]

    return {"settings": _json(row["settings"]), "updated_at": to_datetime(row["updated_at"])}


async def record_cleanup_run_start(*, dry_run: bool, triggered_by: str) -> int:
    """Ghi nhận `cleanup_run_start`."""
    stmt = (
        insert(cleanup_run_history)
        .values(started_at=_now(), dry_run=int(dry_run), triggered_by=triggered_by)
        .returning(cleanup_run_history.c.id)
    )

    return int((await _run(stmt))[0]["id"])


async def record_cleanup_run_finish(run_id: int, *, summary: dict[str, Any], error: str | None = None) -> None:
    """Ghi nhận `cleanup_run_finish`."""
    await _run(
        update(cleanup_run_history)
        .where(cleanup_run_history.c.id == run_id)
        .values(
            finished_at=_now(),
            posts_deleted=int(summary.get("posts") or 0),
            comments_deleted=int(summary.get("comments") or 0),
            snapshots_deleted=int(summary.get("snapshots") or 0),
            batches=int(summary.get("batches") or 0),
            remaining_posts=summary.get("remaining_posts"),
            error=error,
        )
    )


async def list_cleanup_run_history(limit: int = 20) -> list[dict[str, Any]]:
    """Liệt kê `cleanup_run_history`.

    Args:
        limit: Số mục tối đa cần lấy hoặc xử lý.
    """
    c = cleanup_run_history.c
    rows = await _run(
        select(
            c.id,
            c.started_at,
            c.finished_at,
            c.dry_run,
            c.triggered_by,
            c.posts_deleted,
            c.comments_deleted,
            c.snapshots_deleted,
            c.batches,
            c.remaining_posts,
            c.error,
        )
        .order_by(c.started_at.desc())
        .limit(limit)
    )

    return [
        {
            **r,
            "dry_run": bool(r["dry_run"]),
            "started_at": to_datetime(r["started_at"]),
            "finished_at": to_datetime(r["finished_at"]),
        }
        for r in rows
    ]


# discovery_settings / omar_api_settings


async def get_discovery_settings() -> dict[str, Any]:
    """{"enabled": bool, "updated_at": ...} - chưa có dòng nào thì bật (hành vi trước khi có công tắc)."""
    rows = await _run(
        select(discovery_settings.c.enabled, discovery_settings.c.updated_at).where(discovery_settings.c.id == 1)
    )

    if not rows:
        return {"enabled": True, "updated_at": None}

    return {"enabled": bool(rows[0]["enabled"]), "updated_at": to_datetime(rows[0]["updated_at"])}


async def set_discovery_enabled(enabled: bool) -> dict[str, Any]:
    """Đặt `discovery_enabled`."""
    now = _now()
    stmt = insert(discovery_settings).values(id=1, enabled=int(enabled), updated_at=now)
    stmt = stmt.on_conflict_do_update(
        index_elements=["id"], set_={"enabled": stmt.excluded.enabled, "updated_at": now}
    ).returning(discovery_settings.c.enabled, discovery_settings.c.updated_at)
    row = (await _run(stmt))[0]

    return {"enabled": bool(row["enabled"]), "updated_at": to_datetime(row["updated_at"])}


async def get_omar_api_settings() -> dict[str, Any] | None:
    """Lấy `omar_api_settings`.

    Returns:
        Bản ghi đã xử lý hoặc `None` khi không tạo được kết quả.
    """
    c = omar_api_settings.c
    rows = await _run(
        select(c.api_key, c.requests_per_minute, c.daily_requests, c.concurrency, c.updated_at).where(c.id == 1)
    )

    return {**rows[0], "updated_at": to_datetime(rows[0]["updated_at"])} if rows else None


async def set_omar_limits(changes: dict[str, int]) -> None:
    """Đặt `omar_limits`."""
    now = _now()
    stmt = insert(omar_api_settings).values(id=1, updated_at=now, **changes)
    await _run(
        stmt.on_conflict_do_update(
            index_elements=["id"], set_={**{name: stmt.excluded[name] for name in changes}, "updated_at": now}
        )
    )


async def upsert_omar_api_key(api_key: str) -> dict[str, Any]:
    """Thêm mới hoặc cập nhật khoá `omar_api`.

    Args:
        api_key: Khoá xác thực API.
    """
    now = _now()
    stmt = insert(omar_api_settings).values(id=1, api_key=api_key, updated_at=now)
    stmt = stmt.on_conflict_do_update(
        index_elements=["id"], set_={"api_key": stmt.excluded.api_key, "updated_at": now}
    ).returning(omar_api_settings.c.api_key, omar_api_settings.c.updated_at)
    row = (await _run(stmt))[0]

    return {**row, "updated_at": to_datetime(row["updated_at"])}


async def get_external_api_key(name: str) -> str | None:
    """Lấy khoá `external_api`.

    Returns:
        Chuỗi tìm được hoặc `None` khi không tạo được kết quả.
    """
    rows = await _run(select(external_api_keys.c.api_key).where(external_api_keys.c.name == name))

    return (rows[0]["api_key"] or None) if rows else None


async def set_external_api_key(name: str, api_key: str) -> None:
    """Đặt khoá `external_api`."""
    stmt = insert(external_api_keys).values(name=name, api_key=api_key, updated_at=_now())
    await _run(
        stmt.on_conflict_do_update(
            index_elements=["name"], set_={"api_key": stmt.excluded.api_key, "updated_at": stmt.excluded.updated_at}
        )
    )

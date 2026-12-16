"""Danh sách phim + CRUD trên dashboard. GET vẫn cấp dữ liệu cho ô chọn phim của bộ
chọn từ khoá và trang Movies; POST/PATCH/DELETE cho phép nhân viên thêm hoặc chỉnh
phim mà không rời dashboard. Xoá là tắt mềm (soft disable) để các từ khoá/bài hiện
có vẫn giữ movie_id."""

from __future__ import annotations

import re

from fastapi import APIRouter

from app.core.errors import NotFoundError, UpstreamError, ValidationError
from app.repositories.d1.movies.movies import create_movie, disable_movie, list_movies, update_movie
from app.repositories.d1.reports.report_data import MIN_COMMENTS_FOR_REPORT
from app.schemas.movies import MovieCreate, MovieOut, MovieUpdate
from app.services.reports.report_queue import enqueue_report_job, get_report_job
from app.services.reports.social_topic import get_movie_for_report

router = APIRouter(prefix="/movies", tags=["movies"])

_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _check_released_at(value: str | None) -> None:
    """Kiểm tra `released_at`."""
    if value and not _DATE.match(value.strip()):
        raise ValidationError("Release date must be YYYY-MM-DD", error_code="release_date_invalid")


@router.get("", response_model=list[MovieOut])
async def movies() -> list[MovieOut]:
    rows = await list_movies()

    return [MovieOut(**row) for row in rows]


@router.post("", response_model=MovieOut)
async def create(payload: MovieCreate) -> MovieOut:
    """Tạo bản ghi phim từ dữ liệu do client gửi.

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    if not payload.title.strip():
        raise ValidationError("Title must not be empty", error_code="movie_title_empty")
    _check_released_at(payload.released_at)
    row = await create_movie(payload.model_dump())

    if row is None:
        raise UpstreamError("Could not save the movie", error_code="movie_save_failed")

    return MovieOut(**row)


@router.patch("/{movie_id}", response_model=MovieOut)
async def patch(movie_id: str, payload: MovieUpdate) -> MovieOut:
    """Cập nhật các trường của phim có trong yêu cầu.

    Args:
        movie_id: Mã định danh phim.
        payload: Dữ liệu được chuyển cho thao tác.
    """
    fields = payload.model_dump(exclude_unset=True)

    if "released_at" in fields:
        _check_released_at(fields.get("released_at"))

    if "title" in fields and not (fields.get("title") or "").strip():
        raise ValidationError("Title must not be empty", error_code="movie_title_empty")
    row = await update_movie(movie_id, fields)

    if row is None:
        raise NotFoundError("Movie not found", error_code="movie_not_found")

    return MovieOut(**row)


@router.delete("/{movie_id}")
async def delete(movie_id: str) -> dict[str, bool]:
    """Xoá bản ghi phim theo mã định danh.

    Args:
        movie_id: Mã định danh phim.
    """
    result = await disable_movie(movie_id)

    if result is None:
        raise UpstreamError("Could not remove the movie", error_code="movie_delete_failed")

    if result is False:
        raise NotFoundError("Movie not found", error_code="movie_not_found")

    return {"ok": True}


@router.post("/{movie_id}/generate-report")
async def generate_report(movie_id: str) -> dict[str, str]:
    """Nút "Tạo report" bấm tay (xem MoviesTable của spider-hub-dashboard) - chạy đúng logic theo từng phim như lượt quét
    hằng ngày của scripts/jobs/social_topic_reports.py, cho một phim, khi cần. Chỉ xếp job vào hàng đợi Redis rồi trả về
    ngay (xem app.services.reports.report_queue); tiến trình scheduler mới là nơi chạy, nên restart API không mất job.
    GET .../generate-report là cách dashboard hỏi định kỳ kết quả queued/running/done/failed.

    Args:
        movie_id: Mã định danh phim.
    """
    movie = await get_movie_for_report(movie_id)

    if movie is None:
        raise NotFoundError("Movie not found", error_code="movie_not_found")
    job = await enqueue_report_job(movie_id)

    return {"status": job["status"]}


@router.get("/{movie_id}/generate-report")
async def get_generate_report_status(movie_id: str) -> dict[str, str | None]:
    """Dashboard gọi định kỳ sau khi POST ở trên; trạng thái đọc từ Redis (key report_job:<movie_id>).

    Args:
        movie_id: Mã định danh phim.
    """
    job = await get_report_job(movie_id)

    if job is None:
        return {"status": "not_found", "error": None}
    status = job["status"]
    error = None

    if status == "failed":
        raw_error = job.get("error") or ""

        if raw_error == "insufficient_data":
            error = f"Chưa đủ bình luận đã phân loại cảm xúc để tạo report (cần tối thiểu {MIN_COMMENTS_FOR_REPORT})."
        elif raw_error:
            error = f"Không tạo được report: {raw_error}"
        else:
            error = "Không tạo được report - thử lại sau."

    return {"status": status, "error": error}

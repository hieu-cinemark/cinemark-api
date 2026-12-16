"""Schema API CRUD danh sách phim (`/movies`)."""

from __future__ import annotations

from pydantic import BaseModel, Field


# Bản ghi phim trả về từ API.
class MovieOut(BaseModel):
    id: str
    title: str
    slug: str | None = None
    released_at: str | None = None
    poster_url: str | None = None
    description: str | None = None
    director: str | None = None
    cast: str | None = None
    distributor: str | None = None


# Dữ liệu đầu vào để tạo phim.
class MovieCreate(BaseModel):
    title: str = Field(min_length=1)
    slug: str | None = None
    released_at: str | None = None
    poster_url: str | None = None
    description: str | None = None
    director: str | None = None
    cast: str | None = None
    distributor: str | None = None


# Các trường có thể cập nhật của một phim.
class MovieUpdate(BaseModel):
    title: str | None = None
    slug: str | None = None
    released_at: str | None = None
    poster_url: str | None = None
    description: str | None = None
    director: str | None = None
    cast: str | None = None
    distributor: str | None = None

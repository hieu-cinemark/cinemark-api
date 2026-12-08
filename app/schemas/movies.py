"""Schema API CRUD danh sách phim (`/movies`)."""

from __future__ import annotations

from pydantic import BaseModel, Field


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


class MovieCreate(BaseModel):
    title: str = Field(min_length=1)
    slug: str | None = None
    released_at: str | None = None
    poster_url: str | None = None
    description: str | None = None
    director: str | None = None
    cast: str | None = None
    distributor: str | None = None


class MovieUpdate(BaseModel):
    title: str | None = None
    slug: str | None = None
    released_at: str | None = None
    poster_url: str | None = None
    description: str | None = None
    director: str | None = None
    cast: str | None = None
    distributor: str | None = None

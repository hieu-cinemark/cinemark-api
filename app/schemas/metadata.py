"""Schema API tra cứu metadata phim (`/metadata/*`)."""

from __future__ import annotations

from datetime import date

from pydantic import BaseModel, Field


class ReleaseCheckMovie(BaseModel):
    id: str = Field(min_length=1, max_length=80)
    title: str = Field(min_length=1, max_length=200)
    released_at: date


class ReleaseCheckRequest(BaseModel):
    movies: list[ReleaseCheckMovie] = Field(max_length=40)

"""Schema API kích hoạt Omar (`/omar/*`)."""

from __future__ import annotations

from pydantic import BaseModel


class OmarCommentKeywordsRequest(BaseModel):
    keyword_ids: list[str]
    # None = giữ nguyên tuỳ chọn đã lưu.
    all_videos: bool | None = None


class OmarHashtagRequest(BaseModel):
    movie_id: str
    hashtag: str

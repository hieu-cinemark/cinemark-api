"""Các hằng số nghiệp vụ và kiểu cố định dùng chung trong `cinemark-api` (giữ đồng bộ với `cinemark/packages/contracts`)."""

from __future__ import annotations

from typing import Literal

Platform = Literal["facebook", "threads", "tiktok", "youtube"]
ALL_PLATFORMS: tuple[str, ...] = ("facebook", "threads", "tiktok", "youtube")
META_PLATFORMS: tuple[str, ...] = ("facebook", "threads")
MANUAL_NURTURE_PLATFORMS: tuple[str, ...] = ("threads",)
SCHEDULED_NURTURE_PLATFORMS: frozenset[str] = frozenset({"threads", "tiktok"})

Sentiment = Literal["positive", "neutral", "negative"]
SENTIMENTS: tuple[str, ...] = ("positive", "negative", "neutral")

AuthorTier = Literal["owned", "pro", "media", "outsider"]
AUTHOR_TIERS: tuple[str, ...] = ("owned", "pro", "media", "outsider")
TIER_ALIASES: dict[str, str] = {"fan": "outsider"}
PROTECTED_TIERS: frozenset[str] = frozenset({"owned", "pro", "media"})
SPONTANEOUS_TIERS: frozenset[str] = frozenset({"fan", "outsider"})

ImportTarget = Literal["accounts", "proxies"]
D1_MAX_PARAMS = 100

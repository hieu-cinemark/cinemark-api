"""Tin và kết quả web cho Góc nhìn sau công chiếu: Google News RSS, SerpApi, SearXNG."""

from __future__ import annotations

from pydantic import BaseModel


class SearchSettings(BaseModel):
    """Tin và kết quả web cho Góc nhìn sau công chiếu: Google News RSS, SerpApi, SearXNG."""

    # Google News Light (SerpApi), tin sau công chiếu cập nhật mỗi 72 giờ.
    serpapi_api_key: str | None = None

    # Google News cho "Góc nhìn sau công chiếu": "rss" = Google News RSS miễn phí (app/clients/google.py), "serpapi" = như cũ.
    google_news_provider: str = "rss"
    serpapi_timeout_seconds: float = 120.0

    # Kết quả web (Google Search) cho "Góc nhìn sau công chiếu": "searxng" = SearXNG tự host (miễn phí, 26/11/2026 thay SerpApi),
    # "serpapi" = như cũ (cần SERPAPI_API_KEY). SearXNG phải bật format json trong settings.yml của nó.
    web_search_provider: str = "searxng"
    searxng_url: str = "http://127.0.0.1:8888"
    searxng_timeout_seconds: float = 30.0

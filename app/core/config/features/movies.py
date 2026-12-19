"""Job hằng ngày gợi ý phim sắp chiếu từ TMDB và tự điền phim đang theo dõi."""

from __future__ import annotations

from pydantic import BaseModel


class MovieSuggestionSettings(BaseModel):
    """Job hằng ngày gợi ý phim sắp chiếu từ TMDB và tự điền phim đang theo dõi."""

    # Tắt mặc định: bật trên VPS bằng MOVIE_SUGGESTIONS_ENABLED=true.
    movie_suggestions_enabled: bool = False

    # Giờ chạy mỗi ngày ("HH:MM", giờ Việt Nam).
    movie_suggestions_time: str = "06:15"

    # Khoảng ngày chiếu tại Việt Nam được gợi ý: từ hôm nay trừ past_days đến hôm nay cộng future_days.
    movie_suggestions_past_days: int = 30
    movie_suggestions_future_days: int = 180

    # Số phim tối đa gọi chi tiết TMDB mỗi lượt (phim mới hoặc dữ liệu TMDB đã quá 7 ngày).
    movie_suggestions_tmdb_cap: int = 150

    # Số trang tối đa của danh sách lịch chiếu TMDB (mỗi trang 20 phim).
    movie_suggestions_max_pages: int = 10

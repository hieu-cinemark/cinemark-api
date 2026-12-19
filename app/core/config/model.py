"""Lớp Settings gộp cấu hình theo mảng (mỗi mixin một file trong package này) và hàm tạo instance dùng chung."""

from __future__ import annotations

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict

from app.core.config.features.ai import AiSettings
from app.core.config.features.crawl import CrawlSettings
from app.core.config.features.media import MediaSettings
from app.core.config.features.movies import MovieSuggestionSettings
from app.core.config.features.omar import OmarSettings
from app.core.config.features.relevance import RelevanceSettings
from app.core.config.features.search import SearchSettings
from app.core.config.infra.d1 import D1Settings
from app.core.config.infra.ops import OpsSettings
from app.core.config.infra.server import CoreSettings
from app.core.config.infra.services import InfraSettings
from app.core.config.paths import _REPO_ROOT


class Settings(
    CoreSettings,
    OpsSettings,
    InfraSettings,
    D1Settings,
    AiSettings,
    RelevanceSettings,
    CrawlSettings,
    OmarSettings,
    SearchSettings,
    MediaSettings,
    MovieSuggestionSettings,
    BaseSettings,
):
    """Toàn bộ cấu hình của cinemark-api: mỗi thuộc tính là một biến môi trường (hoặc dòng trong `.env` của repo). Chỉ
    đọc qua instance `settings`; thêm biến mới thì khai báo ở mixin đúng mảng trong package này kèm giá trị mặc định,
    đừng gọi `os.getenv` rải rác."""

    # Đường dẫn tuyệt đối để uvicorn/ingest khởi động từ thư mục khác vẫn đọc đúng .env
    # của repo này (".env" tương đối sẽ bỏ sót DB_MODE đặt rõ trong đó).
    model_config = SettingsConfigDict(
        env_file=str(_REPO_ROOT / ".env"),
        env_file_encoding="utf-8",
        extra="ignore",
    )


@lru_cache
def get_settings() -> Settings:
    """Tạo (một lần, có cache) instance Settings đọc từ biến môi trường / .env."""

    return Settings()

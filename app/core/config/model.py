"""Lớp Settings gộp cấu hình theo mảng (mỗi mixin một file trong package này) và hàm tạo instance dùng chung."""

from __future__ import annotations

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict

from app.core.config.ai import AiSettings
from app.core.config.core import CoreSettings
from app.core.config.crawl import CrawlSettings
from app.core.config.d1 import D1Settings
from app.core.config.infra import InfraSettings
from app.core.config.media import MediaSettings
from app.core.config.omar import OmarSettings
from app.core.config.ops import OpsSettings
from app.core.config.paths import _REPO_ROOT
from app.core.config.relevance import RelevanceSettings
from app.core.config.search import SearchSettings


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

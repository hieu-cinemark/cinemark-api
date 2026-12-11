"""Hạ tầng: Kafka, Redis, Qdrant, data lake R2 và đường dẫn file log của consumer."""

from __future__ import annotations

from pydantic import BaseModel

from app.core.config.paths import _REPO_ROOT


class InfraSettings(BaseModel):
    """Hạ tầng: Kafka, Redis, Qdrant, data lake R2 và đường dẫn file log của consumer."""

    kafka_bootstrap_servers: str = "localhost:9092"

    # Cùng instance Redis mà RedisCache của spider-hub kết nối tới (xem
    # social_crawler/clients/redis.py bên đó) - phía này chỉ đọc, chỉ để báo trạng thái
    # cache session Facebook. Tên biến môi trường giống bên spider-hub để dùng chung một
    # file .env được.
    redis_host: str = "localhost"
    redis_port: int = 6379
    redis_db: int = 0
    redis_password: str | None = None

    # Các file log mà route /logs của dashboard đọc phần cuối - cả hai tiến trình đều là
    # file text thường do ConsoleRenderer của structlog ghi ra (xem
    # spider-hub/social_crawler/logger.py và app/core/logging.py). Mặc định giả định bố
    # cục thư mục anh em mà workspace này đang dùng (cinemark-api/ và spider-hub/ nằm cạnh
    # nhau); ghi đè trong .env nếu bản deploy đặt chúng ở chỗ khác.
    spider_hub_consumer_log_path: str = str(_REPO_ROOT.parent / "spider-hub" / "consumer.log")
    ingest_consumer_log_path: str = str(_REPO_ROOT / "ingest_consumer.log")

    # Data lake R2 qua S3 API (app/clients/databases/lake.py) - một token chỉ có quyền trên bucket
    # lake. Không bắt buộc: chỉ lake writer và script backfill lake cần, và writer từ chối
    # khởi động nếu thiếu.
    r2_endpoint: str | None = None
    r2_access_key_id: str | None = None
    r2_secret_access_key: str | None = None
    lake_bucket: str = "cinemark-lake"

    # Kho vector Qdrant (RAG hỏi đáp bình luận).
    qdrant_url: str = "http://localhost:6333"
    qdrant_api_key: str | None = None

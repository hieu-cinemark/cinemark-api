"""Điểm vào FastAPI - nối logging, bộ chặn request và các handler lỗi tuỳ chỉnh lại với
nhau. Chạy bằng:
    uvicorn app.main:app --reload
"""

from __future__ import annotations

import asyncio

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.ai.retrieval.factory import close_retriever
from app.api.routes.ai.assistant import router as assistant_router
from app.api.routes.ai.rag import router as rag_router
from app.api.routes.auth.auth import router as auth_router
from app.api.routes.connectors.metadata import router as metadata_router
from app.api.routes.connectors.movies import router as movies_router
from app.api.routes.connectors.omar import router as omar_router
from app.api.routes.features.research import router as research_router
from app.api.routes.features.stats import router as stats_router
from app.api.routes.platforms.facebook import router as facebook_router
from app.api.routes.platforms.threads import router as threads_router
from app.api.routes.platforms.tiktok import router as tiktok_router
from app.api.routes.platforms.youtube import router as youtube_router
from app.api.routes.settings.ai import router as settings_ai_router
from app.api.routes.settings.general import router as settings_router
from app.api.routes.settings.importing import router as settings_import_router
from app.api.routes.settings.ops import router as settings_ops_router
from app.api.routes.settings.pools import router as settings_pools_router
from app.api.routes.utils.health import router as health_router
from app.api.routes.utils.jobs import router as jobs_router
from app.api.routes.utils.logs import router as logs_router
from app.clients.utils.kafka import start_kafka_producer, stop_kafka_producer
from app.core.auth import ApiKeyMiddleware, ensure_auth_configured
from app.core.config import settings
from app.core.errors import register_exception_handlers
from app.core.logging import get_logger
from app.core.middleware import RequestContextMiddleware
from app.domain.platforms import COMMENT_CRAWL_PLATFORMS, registered_platforms
from app.services.accounts.config_db.proxy_settings import ensure_proxy_settings_complete
from app.services.accounts.config_db.schedules import (
    ensure_default_comment_crawl_schedules,
    ensure_default_crawl_schedules,
)
from app.services.crawl.queue import refresh_tracker
from app.services.ops import ops_metrics
from app.workers import scheduler

logger = get_logger(__name__)

app = FastAPI(title="spider-api")

app.include_router(rag_router)

# Thêm trước CORS => nằm bên trong CORS, nên cả phản hồi 401 cũng mang header CORS (nếu
# không trình duyệt chỉ thấy "CORS error" thay vì 401).
if not settings.api_auth_key:
    logger.warning("api_auth_disabled", hint="ALLOW_NO_API_AUTH=true: API chạy không xác thực, chỉ dùng ở máy dev")
app.add_middleware(ApiKeyMiddleware, api_key=settings.api_auth_key)
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins_list,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.add_middleware(RequestContextMiddleware)
register_exception_handlers(app)

app.include_router(health_router)
app.include_router(auth_router)
app.include_router(jobs_router)
app.include_router(facebook_router)
app.include_router(threads_router)
app.include_router(tiktok_router)
app.include_router(youtube_router)
app.include_router(stats_router)
app.include_router(logs_router)
app.include_router(movies_router)
app.include_router(settings_router)
app.include_router(settings_ai_router)
app.include_router(settings_ops_router)
# Pool tài khoản + proxy: /settings/proxy-pools (cùng nhóm settings).
app.include_router(settings_pools_router, prefix="/settings")
app.include_router(settings_import_router)
app.include_router(omar_router)
app.include_router(research_router)
app.include_router(metadata_router)
app.include_router(assistant_router)


# ensure_default_crawl_schedules chỉ tạo sẵn một dòng mặc định cho tiện (xem docstring
# của nó) - nó tuyệt đối không được làm treo phần còn lại của quá trình khởi động (mọi
# route, scheduler, Kafka) chỉ vì D1 không truy cập được/chậm. Bước phân giải DNS của một
# request mạng có thể treo lâu hơn timeout của chính request đó - đã gặp thực tế 2026-09-21 khi mạng chập chờn lúc
# khởi động làm treo cả app, kể cả /health, hơn 18 phút mà không có dòng log nào.
_STARTUP_SCHEDULE_SEED_TIMEOUT_SECONDS = 10.0


@app.on_event("startup")
async def on_startup() -> None:
    """Khởi động các thành phần nền khi ứng dụng nhận yêu cầu."""
    # Fail closed: thiếu API_AUTH_KEY thì không khởi động (trừ khi ALLOW_NO_API_AUTH=true).
    ensure_auth_configured(settings.api_auth_key, settings.allow_no_api_auth)
    await start_kafka_producer()

    try:
        await asyncio.wait_for(
            ensure_default_crawl_schedules(registered_platforms()),
            timeout=_STARTUP_SCHEDULE_SEED_TIMEOUT_SECONDS,
        )
    except Exception as exc:  # noqa: BLE001 - khởi tạo lịch mặc định lỗi không được chặn API khởi động
        logger.warning("crawl_schedule_seed_failed", error=exc)

    try:
        await asyncio.wait_for(
            ensure_default_comment_crawl_schedules(COMMENT_CRAWL_PLATFORMS),
            timeout=_STARTUP_SCHEDULE_SEED_TIMEOUT_SECONDS,
        )
    except Exception as exc:  # noqa: BLE001 - khởi tạo lịch mặc định lỗi không được chặn API khởi động
        logger.warning("comment_crawl_schedule_seed_failed", error=exc)

    try:
        await asyncio.wait_for(ensure_proxy_settings_complete(), timeout=_STARTUP_SCHEDULE_SEED_TIMEOUT_SECONDS)
    except Exception as exc:  # noqa: BLE001 - ghi đủ khoá cài đặt lỗi không được chặn API khởi động (thử lại ở lần khởi động sau)
        logger.warning("proxy_settings_complete_failed", error=exc)

    if settings.scheduler_in_web:
        scheduler.start()
        ops_metrics.start_sampler()
    logger.info("app_started")


_SHUTDOWN_STEP_TIMEOUT_SECONDS = 5


@app.on_event("shutdown")
async def on_shutdown() -> None:
    # Việc flush Kafka có giới hạn thời gian: không giới hạn thì nó từng làm
    # `uvicorn --reload` kẹt giữa lúc restart (port đã đóng, worker mới không bao giờ khởi
    # động) vào 2026-09-30.
    """Đóng các thành phần nền và kết nối khi ứng dụng dừng."""
    refresh_tracker.shutdown()
    scheduler.stop()
    ops_metrics.stop_sampler()

    try:
        await asyncio.wait_for(close_retriever(), timeout=_SHUTDOWN_STEP_TIMEOUT_SECONDS)
    except TimeoutError:
        logger.warning("shutdown_step_timeout", step="vector_store")

    try:
        await asyncio.wait_for(stop_kafka_producer(), timeout=_SHUTDOWN_STEP_TIMEOUT_SECONDS)
    except TimeoutError:
        logger.warning("shutdown_step_timeout", step="kafka_producer")

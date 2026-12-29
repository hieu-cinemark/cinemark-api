"""Tab Omar trên spider-hub-dashboard: hạn mức của key, lượt đang chạy, tiến độ từng hashtag, nút Chạy ngay / Dừng
(app/services/omar/tiktok.py). Key, tổng request mỗi ngày, số request đồng thời lưu/đổi qua GET/PUT /settings/omar-api
(app/api/routes/settings/ops.py)."""

from __future__ import annotations

import asyncio
from typing import Any

from fastapi import APIRouter, Query

from app.clients.connectors.omar import OmarStop
from app.core.config import settings
from app.core.errors import NotFoundError, UpstreamError, ValidationError
from app.core.logging import get_logger
from app.domain.keywords import is_multi_hashtag, keyword_hashtags
from app.repositories.d1.config.d1_ops import get_omar_api_settings
from app.repositories.d1.movies.keywords import get_enabled_keywords, get_or_create_keyword, set_keyword_enabled
from app.schemas.omar import OmarCommentKeywordsRequest, OmarHashtagRequest
from app.services.accounts.config_db.omar import omar_limits
from app.services.hashtags import hashtag as omar_hashtag
from app.services.hashtags import tiktok_hashtag_stats
from app.services.omar import comments as omar_comments
from app.services.omar import fetch, pause
from app.services.omar import tiktok as omar_tiktok

logger = get_logger(__name__)

router = APIRouter(prefix="/omar", tags=["omar"])

EXISTS_CHECK_SECONDS = 8.0


@router.get("/status")
async def omar_status() -> dict[str, Any]:
    """Trạng thái tab Omar cho dashboard: key đã đặt chưa, hạn mức của gói (GET /usage), tổng request mỗi ngày / số request đồng
    thời đang đặt, lượt đang chạy, tiến độ từng hashtag và bình luận, trạng thái tạm dừng. Các nguồn độc lập (D1, Redis, API
    Omar) được gọi song song."""
    row = await get_omar_api_settings()
    api_key = ((row or {}).get("api_key") or "").strip()

    async def _usage() -> dict[str, Any] | None:
        return await omar_tiktok.fetch_usage(api_key) if api_key else None

    progress, usage, round_status, paused, comments, limits = await asyncio.gather(
        omar_hashtag.hashtag_progress(),
        _usage(),
        omar_tiktok.round_status_full(),
        pause.get_pause(),
        omar_comments.job_status(),
        omar_limits(),
    )

    return {
        "key_set": bool(api_key),
        # Key dùng được = /usage đọc được. Chưa có key thì None (chưa kiểm tra).
        "key_valid": (usage is not None) if api_key else None,
        "usage": usage,
        # Giới hạn người dùng đặt (0 = theo gói / mặc định): trần request/phút, tổng request mỗi ngày, số request đồng thời.
        "requests_per_minute": int((row or {}).get("requests_per_minute") or 0),
        "daily_requests": limits["daily_requests"],
        "concurrency": limits["concurrency"],
        "default_concurrency": settings.omar_concurrency,
        "round": round_status,
        # Đang dừng chờ hạn mức / key mới: {"reason": "quota"|"key", "until": iso, ...} hoặc None.
        "paused": paused,
        "mode": "continuous",
        "hashtags": progress,
        "comments": {
            **comments,
            "cadence": settings.omar_comments_cadence,
            "weekday": settings.omar_comments_weekday,
            "time": settings.omar_comments_time,
            "top_per_hashtag": settings.omar_comments_top_per_hashtag,
        },
        "totals": {
            "hashtags": len(progress),
            "finished": sum(1 for row in progress if row["done_at"]),
            "started": sum(1 for row in progress if row["pages"] > 0),
            "pages": sum(row["pages"] for row in progress),
            "tiktok_videos": sum(row["video_count"] or 0 for row in progress),
        },
    }


@router.post("/run")
async def omar_run() -> dict[str, bool]:
    """Khởi chạy tác vụ thu thập dữ liệu qua Omar."""
    from app.workers.scheduler import request_omar_run

    # Bấm "Chạy ngay" là bỏ trạng thái dừng (vd. vừa nâng gói / đổi key) - lượt tự kiểm tra lại hạn mức.
    await pause.clear_pause()
    started = await request_omar_run()
    logger.info("omar_manual_run", started=started)

    return {"started": started}


@router.post("/stop")
async def omar_stop() -> dict[str, bool]:
    stopping = await omar_tiktok.request_stop()
    logger.info("omar_manual_stop", stopping=stopping)

    return {"stopping": stopping}


@router.post("/comments/run")
async def omar_comments_run() -> dict[str, Any]:
    """Xếp hàng bình luận tuần ngay (không đợi mốc tuần) rồi mở lượt Omar nếu đang rảnh - lượt đang chạy thì hàng đợi được
    xử lý ở lượt kế tiếp."""
    from app.workers.scheduler import request_omar_run

    job = await omar_comments.enqueue_weekly_job(trigger="manual")
    started = await request_omar_run()
    logger.info("omar_comments_manual_run", videos=job["videos"], started=started)

    return {
        "queued": job["videos"],
        "pending": (await omar_comments.job_status())["pending_videos"],
        "started": started,
    }


@router.get("/comments/keywords")
async def omar_comment_keywords() -> dict[str, Any]:
    """Ô chọn từ khoá cào bình luận ở tab Omar: danh sách đã chọn (rỗng = mọi hashtag TikTok đang bật) + tuỳ chọn cào
    toàn bộ video của các từ khoá đó."""

    return {
        "keyword_ids": await omar_comments.selected_keyword_ids(),
        "all_videos": await omar_comments.all_videos_enabled(),
    }


@router.put("/comments/keywords")
async def omar_set_comment_keywords(payload: OmarCommentKeywordsRequest) -> dict[str, Any]:
    """Cập nhật bộ từ khoá dùng để lọc bình luận từ Omar.

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    saved = await omar_comments.set_selected_keyword_ids(payload.keyword_ids)

    if payload.all_videos is not None:
        await omar_comments.set_all_videos(payload.all_videos)

    # Job của hashtag không còn được chọn bị bỏ khỏi hàng đợi ngay, và lượt tới xếp hàng lại theo danh sách mới.
    removed_jobs = await omar_comments.purge_unwanted_jobs()

    return {
        "keyword_ids": saved,
        "all_videos": await omar_comments.all_videos_enabled(),
        "removed_jobs": removed_jobs,
    }


@router.post("/hashtags")
async def omar_add_hashtag(payload: OmarHashtagRequest) -> dict[str, Any]:
    """Ô "Thêm hashtag" ở tab Omar: người dùng gõ hashtag cho một phim -> kiểm tra có video trên TikTok, tạo (hoặc bật lại)
    từ khoá TikTok, rồi cào ngay tới hết (omar_hashtag.crawl_hashtag_now). Spider TikTok và các lượt Omar sau dùng từ khoá
    này như mọi từ khoá khác.

    Args:
        payload: Dữ liệu được chuyển cho thao tác.
    """
    text = payload.hashtag.strip()

    # "#TenPhim #DienVien": từ khoá nhiều hashtag, giữ từng hashtag. Còn lại như cũ: bỏ "#" đầu rồi viết dính liền.
    if is_multi_hashtag(text):
        tags = keyword_hashtags(text)
    else:
        tags = [text.lstrip("#").replace(" ", "")]

    for tag in tags:
        if len(tag) < 2:
            raise ValidationError("Invalid hashtag", error_code="hashtag_invalid")
    # Kiểm tra trên TikTok qua Omar có lúc >12 giây (đi chung bộ giãn nhịp với lượt Omar đang chạy) - dashboard chỉ chờ
    # 15 giây. Quá EXISTS_CHECK_SECONDS thì coi như chưa biết: vẫn tạo từ khoá và cào; hashtag rỗng thì lượt cào dừng ở trang 1.
    # Nhiều hashtag thì chia đều thời gian chờ cho từng cái.
    verified = True

    for tag in tags:
        try:
            exists = await asyncio.wait_for(fetch.hashtag_exists(tag), timeout=EXISTS_CHECK_SECONDS / len(tags))
        except TimeoutError:
            exists = None

        if exists is False:
            raise ValidationError(
                f"#{tag} has no videos on TikTok", error_code="tiktok_hashtag_no_videos", params={"tag": tag}
            )

        if exists is not True:
            verified = False
    keyword_text = " ".join(f"#{tag}" for tag in tags)
    row = await get_or_create_keyword(payload.movie_id, "tiktok", keyword_text)

    if row is None:
        raise UpstreamError(
            "Could not create the keyword (movie does not exist or is disabled, or D1 failed)",
            error_code="omar_keyword_create_failed",
        )
    await set_keyword_enabled("tiktok", row["id"], True)
    started = omar_hashtag.crawl_hashtag_now(row)
    logger.info("omar_hashtag_added", hashtag=row["keyword"], movie_id=payload.movie_id, started=started)

    return {"keyword": row, "started": started, "verified": verified}


@router.get("/hashtags/search")
async def omar_search_hashtags(q: str = Query(min_length=2, max_length=60)) -> dict[str, Any]:
    """Nút "Tìm hashtag liên quan" ở tab Omar: các hashtag TikTok có tên chứa `q` kèm tổng video / lượt xem, tách mục khớp
    chính xác và các biến thể; `tracked` cho biết hashtag đã là từ khoá của một phim (tiktok_hashtag_stats.search)."""
    name = tiktok_hashtag_stats.clean_name(q)

    if len(name) < 2:
        raise ValidationError("Invalid hashtag", error_code="hashtag_invalid")

    try:
        result = await asyncio.wait_for(
            tiktok_hashtag_stats.search(name), timeout=tiktok_hashtag_stats.SEARCH_TIMEOUT_SECONDS
        )
    except TimeoutError as exc:
        raise UpstreamError("Omar did not answer the hashtag search in time", error_code="omar_search_timeout") from exc
    except OmarStop as exc:
        raise UpstreamError(
            f"Omar refused the search: {exc}", error_code="omar_search_refused", params={"detail": str(exc)}
        ) from exc
    except Exception as exc:
        raise UpstreamError(
            f"Omar hashtag search failed: {type(exc).__name__}",
            error_code="omar_search_failed",
            params={"error_type": type(exc).__name__},
        ) from exc

    if result is None:
        raise ValidationError("Omar API key is not set", error_code="omar_key_missing")

    return result


@router.post("/hashtags/{keyword_id}/recrawl")
async def omar_recrawl_hashtag(keyword_id: str) -> dict[str, Any]:
    """Nút "Cào lại" trên từng dòng bảng tiến độ hashtag: bỏ con trỏ của hashtag và cào lại từ trang đầu ngay, độc lập với lượt
    Omar đang chạy (nhịp theo omar_manual_requests_per_minute). started=False khi hashtag đang được cào riêng.

    Args:
        keyword_id: Mã định danh từ khoá.
    """
    keywords = await get_enabled_keywords(platform="tiktok")
    keyword = next((k for k in keywords if k["id"] == keyword_id and str(k["keyword"]).startswith("#")), None)

    if keyword is None:
        raise NotFoundError("Enabled TikTok hashtag not found", error_code="tiktok_hashtag_not_found")
    started = await omar_hashtag.recrawl_hashtag_now(keyword)
    logger.info("omar_hashtag_recrawl", hashtag=keyword["keyword"], started=started)

    return {"keyword_id": keyword_id, "hashtag": keyword["keyword"], "started": started}

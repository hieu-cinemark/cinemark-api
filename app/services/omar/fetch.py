"""Gọi Omar API cho hashtag TikTok: một trang video, kiểm tra hashtag tồn tại, thông tin hashtag, và đẩy video vào Kafka."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import httpx

from app.clients.connectors.omar import (
    OmarStop,
    hashtag_info,
    hashtag_search_results,
    next_cursor,
    omar_get,
    videos_of,
)
from app.clients.utils.kafka import publish_raw_post
from app.core.config import settings
from app.core.logging import get_logger
from app.domain.keywords import has_all_hashtags, is_multi_hashtag, video_hashtags
from app.services.accounts.config_db.omar import omar_api_key
from app.services.omar.budget import Pacer
from app.services.omar.seen import claim_unseen, forget_seen

logger = get_logger(__name__)


async def publish_videos(mapped: list[dict[str, Any]], keyword_id: str, stats: dict[str, Any]) -> None:
    """Gửi video đã map lên raw_posts như spider (chống trùng qua tập seen dùng chung với spider, claim_unseen)."""
    brand_new: set[str] = set()
    fresh_ids = await claim_unseen([video["video_id"] for video in mapped], brand_new)

    for video in mapped:
        if video["video_id"] not in fresh_ids:
            stats["skipped_seen"] = int(stats.get("skipped_seen") or 0) + 1
            continue
        was_sent = await publish_raw_post(
            key=f"tiktok:{video['video_id']}", value={"platform": "tiktok", "keyword_id": keyword_id, **video}
        )
        stats["published"] = int(stats.get("published") or 0) + int(was_sent)

        if not was_sent:
            brand_new.discard(video["video_id"])
            await forget_seen(video["video_id"])  # chưa tới Kafka: lần sau gửi lại


def keep_matching_videos(
    keyword_text: str, videos: list[dict[str, Any]], stats: dict[str, Any]
) -> list[dict[str, Any]]:
    """Từ khoá nhiều hashtag: chỉ giữ video (dạng gốc) có đủ mọi hashtag, đếm số bị loại vào stats["filtered"]. Video bị loại
    không đi qua claim_unseen nên không bị đánh dấu đã thấy. Từ khoá một hashtag: trả nguyên danh sách.

    Args:
        keyword_text: Từ khoá đã cấu hình.
        videos: Video dạng gốc của một trang.
        stats: Thống kê của lượt, được cập nhật tại chỗ.
    """

    if not is_multi_hashtag(keyword_text):
        return videos
    kept = []

    for video in videos:
        if has_all_hashtags(keyword_text, video_hashtags(video)):
            kept.append(video)
    filtered = len(videos) - len(kept)

    if filtered:
        stats["filtered"] = int(stats.get("filtered") or 0) + filtered
        logger.info("omar_videos_filtered_hashtags", hashtag=keyword_text, filtered=filtered, kept=len(kept))

    return kept


async def choose_query_tag(
    client: httpx.AsyncClient, pacer: Pacer, api_key: str, tags: list[str], take: Callable[[], bool]
) -> tuple[str, dict[str, Any]]:
    """(hashtag đem đi cào, hashtag_info của nó) cho từ khoá nhiều hashtag: hashtag ít video nhất theo hashtag_info (ít trang phải
    lật nhất); không biết số video thì hashtag đầu tiên, info rỗng.

    Args:
        client: HTTP client.
        pacer: Bộ giãn nhịp gọi Omar.
        api_key: Key Omar.
        tags: Các hashtag của từ khoá.
        take: Xin một request từ ngân sách; False thì dừng hỏi.
    """
    best_tag = tags[0]
    best_info: dict[str, Any] = {}

    for tag in tags:
        if not take():
            break

        try:
            info = await fetch_hashtag_info(client, pacer, api_key, tag)
        except OmarStop:
            raise
        except Exception as exc:  # noqa: BLE001 - không biết số video của hashtag này thì xét các hashtag còn lại
            logger.warning("omar_hashtag_info_failed", hashtag=tag, error=exc)
            continue
        count = info.get("video_count") or 0

        if count > 0 and (not best_info or count < best_info["video_count"]):
            best_tag = tag
            best_info = info

    return best_tag, best_info


def apply_query_tag(entry: dict[str, Any], tags: list[str], tag: str, info: dict[str, Any]) -> None:
    """Ghi hashtag vừa chọn (kèm hashtag_info) vào con trỏ. Trước đó nếu đã cào tạm bằng hashtag đầu tiên mà nay chọn hashtag
    khác thì con trỏ cũ không dùng được nữa, cào lại từ đầu.

    Args:
        entry: Con trỏ của từ khoá, được cập nhật tại chỗ.
        tags: Các hashtag của từ khoá.
        tag: Hashtag vừa chọn.
        info: hashtag_info của hashtag vừa chọn.
    """

    if tag != tags[0]:
        for field_name in ("cursor", "pages", "empty", "stalls"):
            entry.pop(field_name, None)
    entry.pop("hashtag_id", None)
    entry.update(info)
    entry["query_tag"] = tag


async def fetch_page(
    client: httpx.AsyncClient, pacer: Pacer, api_key: str, hashtag: str, cursor: str, hashtag_id: str | None = None
) -> tuple[list[dict[str, Any]], str | None, str | None]:
    """Một trang hashtag_videos -> (video gốc, cursor kế tiếp hoặc None khi hết, hashtag_id). Có `hashtag_id` (lưu từ trang
    trước) thì gọi bằng `id` - Omar bỏ qua bước tra tên hashtag, nhanh hơn và tránh lỗi tra tên."""
    params = {"id": hashtag_id, "cursor": cursor} if hashtag_id else {"name": hashtag, "cursor": cursor}
    data = await omar_get(client, pacer.wait, api_key, "hashtag_videos", params)

    if data is None:
        return [], None, hashtag_id  # hashtag không tồn tại

    return videos_of(data), next_cursor(data), str(data.get("hashtag_id") or "") or hashtag_id


async def hashtag_exists(hashtag: str) -> bool | None:
    """Hashtag có video trên TikTok không (trang 1 của hashtag_videos). None khi không biết (chưa có key, Omar lỗi khác).
    Omar trả 424 cho hashtag không tồn tại (đo biến thể kiểu #ChiChiEmEm32026 luôn 424, #chichiemem3 có video)."""
    api_key = await omar_api_key()

    if not api_key:
        return None
    async with httpx.AsyncClient(timeout=httpx.Timeout(60.0)) as client:
        try:
            data = await omar_get(
                client,
                Pacer(settings.omar_requests_per_minute).wait,
                api_key,
                "hashtag_videos",
                {"name": hashtag.lstrip("#"), "cursor": "0"},
                retries=1,
            )
        except httpx.HTTPStatusError as exc:
            return False if exc.response.status_code == 424 else None
        except Exception as exc:  # noqa: BLE001 - không kiểm tra được thì coi như chưa biết
            logger.warning("omar_hashtag_check_failed", error=exc, hashtag=hashtag)

            return None

    return bool(data and data.get("videos"))


async def fetch_hashtag_info(client: httpx.AsyncClient, pacer: Pacer, api_key: str, hashtag: str) -> dict[str, Any]:
    """Tổng số video / lượt xem TikTok báo cho hashtag (hashtag_info, format=clean) - để biết đã cào được bao nhiêu phần."""
    # 424 ở endpoint này thường là "Hashtag not found or lookup failed" - chỉ thử lại một lần.
    data = await omar_get(client, pacer.wait, api_key, "hashtag_info", {"name": hashtag, "format": "clean"}, retries=1)

    return hashtag_info(data)


async def search_hashtags(client: httpx.AsyncClient, pacer: Pacer, api_key: str, query: str) -> list[dict[str, Any]]:
    """Các hashtag TikTok có tên chứa `query` (search_hashtags, format=clean), kèm số video / lượt xem của từng cái. Một trang
    (tối đa ~10 hashtag) là đủ để thấy hashtag chính và các biến thể gần giống."""
    data = await omar_get(
        client,
        pacer.wait,
        api_key,
        "search_hashtags",
        {"query": query.lstrip("#"), "cursor": "0", "format": "clean"},
        retries=1,
    )

    return hashtag_search_results(data)

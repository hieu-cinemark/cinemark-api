"""Cào video TikTok theo hashtag qua Omar API (dev.omar-thing.site, client ở app/clients/omar.py) - chạy LIÊN TỤC khi key đúng
(scheduler/omar.omar_tick mở lượt mỗi giờ / ngay khi hết tạm dừng), song song với spider TikTok của spider-hub. Video đi qua ĐÚNG
đường ingest của spider: publish lên topic raw_posts với key "tiktok:<video_id>" và cùng tên trường TikTokVideoItem
(clients/omar.map_video), nên ingest consumer lọc liên quan, chống trùng, cập nhật tương tác và chọn bài cào comment như mọi
bài TikTok khác.

API key + tổng request mỗi ngày + số request đồng thời đọc từ bảng omar_api_settings trên D1 (nhập ở dashboard > Settings >
Omar). Không có key thì bỏ qua.

Mỗi hashtag được cào TỚI HẾT kết quả (hashtag_videos), con trỏ + id hashtag lưu trong Redis (omar:hashtag_state) - hết ngân sách thì
lượt sau đi tiếp (xem run_omar_round). Ngân sách mỗi lượt = hạn mức ngày còn lại của GÓI (GET /usage), nếu người dùng đặt
tổng request mỗi ngày thấp hơn thì theo số đó; nhịp gọi giữ dưới giới hạn mỗi phút của gói; 429 chờ Retry-After, 424 thử lại,
401/403 (key sai / hết hạn) và hết hạn mức ngày dừng lượt.

hashtag_videos trả response gốc của TikTok nên có đủ tác giả (tick xanh, follower, tài khoản shop, nhãn quảng cáo) - mỗi bài lưu
kèm các tín hiệu đó trong raw_json."""

from __future__ import annotations

import asyncio
import heapq
import itertools
import json
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, date, datetime, timedelta
from typing import Any

import httpx
from sqlalchemy import select

from app.clients.connectors.omar import OmarStop, fetch_usage, map_video
from app.clients.databases.redis import get_redis_client
from app.core.config import settings
from app.core.jsonutil import loads_or_none
from app.core.logging import get_logger
from app.core.time import VN_TZ, vn_day, vn_day_key
from app.domain.keywords import is_multi_hashtag, keyword_hashtags, query_hashtag
from app.repositories.d1.movies.keywords import get_enabled_keywords
from app.repositories.d1.sql import d1_exec
from app.repositories.d1.tables import movies
from app.services.accounts.config_db.omar import omar_api_key, omar_limits, omar_requests_cap
from app.services.omar import comments, control

logger = get_logger(__name__)

from app.services.hashtags.hashtag import MAX_PAGE_FAILURES, RESET_KEEP, STATE_KEY, manual_running
from app.services.omar.budget import Budget, Pacer
from app.services.omar.fetch import (
    apply_query_tag,
    choose_query_tag,
    fetch_hashtag_info,
    fetch_page,
    keep_matching_videos,
    publish_videos,
)
from app.services.omar.pause import (
    LAST_ROUND_KEY,
    RESUME_SLACK_SECONDS,
    _round,
    last_round,
    log_stop,
    pause_after_round,
    set_pause,
)
from app.services.omar.seen import count_cooccur

# Trang rỗng liên tiếp mà vẫn has_more: coi như đã hết (tránh lặp vô hạn nếu Omar trả cursor lỗi).
_MAX_EMPTY_PAGES = 3
# Trang rỗng GIỮA CHỪNG (cursor khác "0") thường là Omar/TikTok giới hạn tạm thời - gọi lại sau vài phút lại có data (đo
# 16/10/2026). Để từ khoá đó chờ rồi gọi lại đúng cursor, lần chờ thứ n = n x _EMPTY_RETRY_SECONDS (3, 6, 9 phút), tối
# đa _EMPTY_RETRIES lần; vẫn rỗng thì để đó (giữ cursor, lượt sau đi tiếp) và làm từ khoá khác. Hashtag "để đó" _MAX_STALL_ROUNDS lượt liền thì coi là đã hết.
_EMPTY_RETRY_SECONDS = 180.0
_EMPTY_RETRIES = 3
_MAX_STALL_ROUNDS = 3
# Khoảng tối thiểu giữa hai request của CÙNG một từ khoá - các worker xen kẽ giữa các từ khoá thay vì gọi dồn một từ khoá.
_KEYWORD_GAP_SECONDS = 3.0


async def run_round_robin(
    items: list[Any],
    step: Callable[[Any], Awaitable[float | None]],
    *,
    workers: int,
    should_stop: Callable[[], bool],
) -> None:
    """Chạy `step` xoay vòng trên `items` với tối đa `workers` worker song song: mỗi lần một worker lấy item sẵn sàng sớm
    nhất, gọi step (một trang), step trả về số giây chờ trước lần gọi kế của item đó (xếp lại hàng) hoặc None (item xong).
    Một item chỉ ở một worker tại một thời điểm, nên các request xen kẽ giữa các từ khoá."""

    if not items:
        return
    order = itertools.count()
    heap: list[tuple[float, int, Any]] = [(0.0, next(order), item) for item in items]
    busy = 0

    async def worker() -> None:
        nonlocal busy

        while not should_stop():
            if not heap:
                if busy == 0:
                    return
                await asyncio.sleep(0.5)  # item đang ở worker khác có thể được xếp lại
                continue
            wait = heap[0][0] - time.monotonic()
            if wait > 0:
                await asyncio.sleep(min(wait, 1.0))
                continue
            _, _, item = heapq.heappop(heap)
            busy += 1
            try:
                delay = await step(item)
            finally:
                busy -= 1
            if delay is not None:
                heapq.heappush(heap, (time.monotonic() + delay, next(order), item))

    await asyncio.gather(*(worker() for _ in range(max(1, min(workers, len(items))))))


def plan_budget(day: dict[str, Any], *, daily_cap: int, reserve: int, hour_cap: int) -> tuple[int, int | None]:
    """(ngân sách request của lượt, số giây tới lúc reset ngày hoặc None khi không biết) từ phần `day` của GET /usage.

    Chạy liên tục: dùng hết hạn mức ngày còn lại (trừ `reserve` chừa cho chạy tay) ngay trong lượt - lượt có thể dài nhiều giờ,
    scheduler không mở lượt chồng lên; hết thì chờ reset ngày / key mới. `daily_cap` là tổng request mỗi ngày người dùng đặt
    ở tab Omar (0 = theo gói): thấp hơn hạn mức của gói thì lấy số đó, đã dùng bao nhiêu hôm nay lấy từ chính /usage. Không đọc
    được /usage thì chỉ dùng một phần tư trần mỗi giờ (và không quá `daily_cap`)."""

    if day.get("remaining") is None:
        budget = hour_cap // 4

        if daily_cap > 0:
            budget = min(budget, daily_cap)

        return budget, None

    remaining = int(day["remaining"])
    resets_in = int(day.get("resets_in") or 0)

    if daily_cap > 0 and day.get("used") is not None:
        remaining = min(remaining, max(0, daily_cap - int(day["used"])))

    return max(0, remaining - reserve), resets_in


async def _movie_priority() -> dict[str, float]:
    """movie_id -> số ngày lệch khỏi ngày chiếu (nhỏ = gần ngày chiếu, cào trước)."""
    rows = await d1_exec(select(movies.c.id, movies.c.released_at), quiet=True) or []
    today = datetime.now(tz=VN_TZ).date()
    priority: dict[str, float] = {}

    for row in rows:
        try:
            release_date = datetime.fromisoformat(str(row["released_at"])[:10]).date()
            priority[row["id"]] = abs((release_date - today).days)
        except TypeError, ValueError:
            priority[row["id"]] = 365.0

    return priority


# Cờ dừng phản chiếu trong bộ nhớ của tiến trình đang chạy lượt: should_stop đọc đồng bộ ở rất nhiều chỗ nên không hỏi Redis
# mỗi lần. Nhịp tim của lượt (_heartbeat) đọc cờ dừng ở Redis (omar:stop_requested, đặt từ web) rồi bật cờ này.
_stop_requested = False


def _now_utc() -> datetime:
    """Thời điểm hiện tại (UTC). Tách ra hàm riêng để test đổi ngày giữa lượt."""

    return datetime.now(tz=UTC)


def round_status() -> dict[str, Any]:
    """Trạng thái lượt Omar trong tiến trình này kèm cờ stop_requested, cho dashboard. Trả về dict."""

    return {**_round, "stop_requested": _stop_requested}


async def round_status_full() -> dict[str, Any]:
    """Trạng thái lượt Omar đúng giữa các tiến trình: lượt đang chạy trong tiến trình này thì lấy số liệu sống ở đây; lượt đang
    chạy ở tiến trình khác (scheduler riêng) thì lấy từ khoá omar:running trong Redis; không có lượt nào thì lấy lượt gần
    nhất đã lưu ở Redis."""

    if _round["running"] or _round["started_at"]:
        status = round_status()
        status["stop_requested"] = bool(status["stop_requested"]) or await control.is_stop_requested()

        return status
    running = await control.get_running()

    if running is not None:
        return {
            "running": True,
            "trigger": running.get("trigger"),
            "started_at": running.get("started_at"),
            "finished_at": None,
            "stats": running.get("stats") or {},
            "stop_requested": await control.is_stop_requested(),
        }
    saved = await last_round()

    if saved:
        status = saved
    else:
        status = _round

    return {**status, "running": False, "stop_requested": False}


def is_running() -> bool:
    """Có lượt Omar đang chạy trong tiến trình này không. Trả về True/False.

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """

    return bool(_round["running"])


async def is_running_anywhere() -> bool:
    """Có lượt Omar đang chạy ở bất kỳ tiến trình nào không: trong tiến trình này hoặc khoá omar:running trong Redis."""

    if _round["running"]:
        return True

    return await control.get_running() is not None


async def request_stop() -> bool:
    """Dừng lượt đang chạy (ở tiến trình này hoặc tiến trình khác) sau request hiện tại - con trỏ đã lưu sau mỗi trang. Đặt
    cờ ở Redis để tiến trình chạy lượt thấy. False khi không có lượt nào chạy."""
    global _stop_requested

    local = bool(_round["running"])

    if not local and await control.get_running() is None:
        return False

    if local:
        _stop_requested = True
    await control.set_stop_requested()

    return True


def claim_round(trigger: str) -> bool:
    """Bật cờ đang chạy NGAY khi ra lệnh (đồng bộ, trước khi task kịp chạy) - không thì bấm "Chạy ngay" hai lần, hoặc bấm
    đúng lúc lượt theo lịch vừa kích hoạt, mở hai lượt song song tranh con trỏ và tốn gấp đôi request. False khi đang
    có lượt chạy."""
    global _stop_requested

    if _round["running"]:
        return False
    _stop_requested = False
    _round.update(
        running=True, trigger=trigger, started_at=datetime.now(tz=UTC).isoformat(), finished_at=None, stats={}
    )

    return True


async def _heartbeat() -> None:
    """Nhịp tim của lượt đang chạy (task nền): gia hạn khoá omar:running (kèm số liệu sống cho web đọc) và đọc cờ dừng ở
    Redis để bật _stop_requested. Lỗi Redis chỉ cảnh báo - lượt vẫn chạy."""
    global _stop_requested

    while True:
        try:
            payload = control.running_payload(_round["trigger"], _round["started_at"])
            payload["stats"] = _round["stats"]
            await control.write_running(payload)

            if await control.is_stop_requested():
                _stop_requested = True
        except Exception as exc:  # noqa: BLE001 - nhịp sau thử lại
            logger.warning("omar_control_failed", action="heartbeat", error=exc)
        await asyncio.sleep(control.HEARTBEAT_SECONDS)


async def run_omar_round_tracked(trigger: str) -> dict[str, Any]:
    """run_omar_round kèm thống kê sống cho dashboard. Bên gọi phải claim_round(trigger) thành công trước. Đặt khoá
    omar:running (gia hạn bằng nhịp tim) để tiến trình web thấy lượt đang chạy và gửi được lệnh dừng."""
    global _stop_requested

    heartbeat: asyncio.Task[None] | None = None

    try:
        # Lệnh dừng cũ (của lượt trước) không được dừng lượt mới.
        await control.clear_stop_requested()
        await control.write_running(control.running_payload(_round["trigger"], _round["started_at"]))
    except Exception as exc:  # noqa: BLE001 - không có Redis thì lượt vẫn chạy, chỉ web không thấy được
        logger.warning("omar_control_failed", action="mark_running", error=exc)
    heartbeat = asyncio.create_task(_heartbeat())

    try:
        return await run_omar_round(live=_round["stats"])
    finally:
        heartbeat.cancel()
        _round.update(running=False, finished_at=datetime.now(tz=UTC).isoformat())
        _stop_requested = False

        try:
            await control.clear_running()
            await control.clear_stop_requested()
        except Exception as exc:  # noqa: BLE001 - khoá tự hết hạn sau RUNNING_TTL_SECONDS
            logger.warning("omar_control_failed", action="clear_running", error=exc)

        try:
            await get_redis_client().set(LAST_ROUND_KEY, json.dumps(_round, default=str), ex=30 * 24 * 3600)
        except Exception as exc:  # noqa: BLE001 - chỉ là thông tin hiển thị
            logger.warning("omar_last_round_save_failed", error=exc)


_CONTINUE = object()  # _handle_empty_page: trang rỗng đã hết lượt thử, xử lý như trang thường


class _OmarRound:
    """Trạng thái và các bước của MỘT lượt cào hashtag. Trước đây là ~300 dòng closure của run_omar_round dùng chung `halted`,
    `state`, `stats`; gom thành object để từng bước đọc và test được riêng. `stats` được cập nhật tại chỗ (dashboard đọc sống)."""

    def __init__(
        self,
        *,
        client: httpx.AsyncClient,
        api_key: str,
        redis: Any,
        state: dict[str, dict[str, Any]],
        stats: dict[str, Any],
        pacer: Pacer,
        spend: Budget,
        now: datetime,
    ) -> None:
        """Khởi tạo `_OmarRound`."""
        self.client = client
        self.api_key = api_key
        self.redis = redis
        self.state = state
        self.stats = stats
        self.pacer = pacer
        self.spend = spend
        self.now = now
        self.halted = False
        self.entries: dict[str, dict[str, Any]] = {}  # con trỏ đang cào trong lượt này (crawl_page)
        self.failures: dict[str, int] = {}
        self.empty_tries: dict[str, int] = {}
        # Từ khoá nhiều hashtag chưa chọn được hashtag đem đi cào ở lượt này: không hỏi lại mỗi trang.
        self.unchosen: set[str] = set()
        # Ngày VN của lượt (đổi khi lượt chạy qua nửa đêm VN -> lập lại danh sách hashtag, xem replan).
        self.plan_day = vn_day(now)
        self.keywords: list[dict[str, Any]] = []
        self.priority: dict[str, float] = {}
        self.missing_before = (now - timedelta(hours=settings.omar_missing_recheck_hours)).isoformat()
        self.recrawl_gap_before = (now - timedelta(hours=settings.omar_recrawl_min_hours)).isoformat()
        self.info_before = (now - timedelta(days=settings.omar_hashtag_info_days)).isoformat()

    # trạng thái chung

    def should_stop(self) -> bool:
        """Lượt cần dừng chưa: có lệnh dừng từ dashboard hoặc đã bị halt (hết hạn mức, key sai). Trả về True/False.

        Returns:
            `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
        """

        return _stop_requested or self.halted

    def halt(self, exc: OmarStop) -> None:
        """Dừng cả lượt (hết hạn mức ngày, key sai...); chỉ ghi nhận lần đầu.

        Args:
            exc: Ngoại lệ bắt được.
        """

        if not self.halted:
            self.halted = True
            self.stats["stopped"] = str(exc)[:100]
            log_stop(exc)

    def entry_of(self, keyword: dict[str, Any]) -> dict[str, Any]:
        """Con trỏ/thông tin đã lưu của hashtag (dict rỗng nếu chưa có). Trả về dict.

        Args:
            keyword: Từ khoá cần xử lý.
        """

        return self.state.get(keyword["id"]) or {}

    async def save(self, keyword_id: str, entry: dict[str, Any]) -> None:
        """Lưu con trỏ của hashtag vào bộ nhớ lượt và Redis (lỗi Redis chỉ cảnh báo). Không trả gì."""
        self.state[keyword_id] = entry

        try:
            await self.redis.hset(STATE_KEY, keyword_id, json.dumps(entry))
        except Exception as exc:  # noqa: BLE001 - mất con trỏ chỉ làm lần sau cào lại từ đầu
            logger.warning("omar_state_save_failed", error=exc)

    # chọn hashtag

    def missing(self, keyword: dict[str, Any]) -> bool:
        """Hashtag bị đánh dấu không có trên TikTok gần đây (chưa tới lúc kiểm tra lại) không. Trả về True/False.

        Args:
            keyword: Từ khoá cần xử lý.
        """

        return (self.entry_of(keyword).get("missing_at") or "") >= self.missing_before

    def recrawl_due(self, done_at: str) -> bool:
        """Hashtag xong lúc `done_at` đã tới hạn cào lại theo NGÀY LỊCH VN chưa: số ngày VN từ ngày xong tới hôm nay >=
        settings.omar_recrawl_days (mặc định 1 = hashtag xong tối qua thì sáng nay được cào lại, không phải đợi đủ 24 giờ).
        omar_recrawl_min_hours KHÔNG áp dụng cho quy tắc này. `done_at` hỏng thì coi như tới hạn.

        Args:
            done_at: Thời điểm cào xong lần trước (ISO).
        """

        try:
            done_day = date.fromisoformat(vn_day_key(done_at))
        except ValueError:
            return True
        today = date.fromisoformat(self.plan_day)

        return (today - done_day).days >= settings.omar_recrawl_days

    def todo(self, keyword: dict[str, Any]) -> bool:
        """Hashtag cần cào ở lượt này không: không bị missing, và chưa cào xong hoặc đã tới hạn cào lại theo ngày VN. Trả về True/False.

        Args:
            keyword: Từ khoá cần xử lý.
        """
        entry = self.entry_of(keyword)

        if self.missing(keyword):
            return False

        if not entry.get("done_at"):
            return True

        return self.recrawl_due(str(entry["done_at"]))

    def plan_keywords(
        self, keywords: list[dict[str, Any]], priority: dict[str, float]
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
        """(cần cào, cào lại, cần làm mới hashtag_info). Hashtag chưa cào trang nào trước (hashtag mới thêm), rồi phim gần ngày
        chiếu trước; cào lại thì hashtag xong lâu nhất trước."""

        def deep_order(keyword: dict[str, Any]) -> tuple[bool, float, str]:
            """Khoá sắp xếp hàng cần cào: chưa cào trang nào trước, rồi phim gần ngày chiếu, rồi theo id.

            Args:
                keyword: Từ khoá cần xử lý.
            """
            started = int(self.entry_of(keyword).get("pages") or 0) > 0
            return started, priority.get(keyword["movie_id"], 365.0), keyword["id"]

        def fresh_order(keyword: dict[str, Any]) -> str:
            """Khoá sắp xếp hàng cào lại: hashtag xong lâu nhất trước.

            Args:
                keyword: Từ khoá cần xử lý.
            """
            return self.entry_of(keyword).get("done_at") or ""

        deep_candidates = []

        for keyword in keywords:
            if self.todo(keyword):
                deep_candidates.append(keyword)
        deep = sorted(deep_candidates, key=deep_order)

        fresh_candidates = []

        for keyword in keywords:
            if self.todo(keyword) or self.missing(keyword):
                continue
            if (self.entry_of(keyword).get("done_at") or "") < self.recrawl_gap_before:
                fresh_candidates.append(keyword)
        fresh = sorted(fresh_candidates, key=fresh_order)

        stale_info = []

        for keyword in keywords:
            if (self.entry_of(keyword).get("info_at") or "") < self.info_before:
                stale_info.append(keyword)

        return deep, fresh, stale_info

    # gọi Omar

    async def refresh_info(self, keyword: dict[str, Any]) -> None:
        """Tổng video / lượt xem của một hashtag (hashtag_info), làm mới mỗi settings.omar_hashtag_info_days ngày.

        Args:
            keyword: Từ khoá cần xử lý.
        """
        entry = self.entry_of(keyword)

        if is_multi_hashtag(keyword["keyword"]) and (entry.get("info_at") or "") >= self.info_before:
            return  # vừa hỏi hashtag_info lúc chọn hashtag đem đi cào

        if is_multi_hashtag(keyword["keyword"]) and not entry.get("query_tag"):
            # Chưa chọn hashtag đem đi cào: chọn luôn ở đây để hashtag_id lưu lại đúng là của hashtag đó.
            if self.should_stop():
                return
            entry = dict(entry)
            await self._choose_query_tag(keyword, entry)

            if entry.get("query_tag"):
                await self.save(keyword["id"], entry)
            return

        if self.should_stop() or not self.spend.take():
            return
        self.stats["requests"] += 1
        tag = query_hashtag(str(keyword["keyword"]), entry.get("query_tag"))

        try:
            info = await fetch_hashtag_info(self.client, self.pacer, self.api_key, tag)
        except OmarStop:
            raise
        except Exception as exc:  # noqa: BLE001 - thử lại sau một ngày (lùi info_at), không phải mỗi lượt
            logger.warning("omar_hashtag_info_failed", hashtag=keyword["keyword"], error=exc)
            retry_at = datetime.now(tz=UTC) - timedelta(days=settings.omar_hashtag_info_days - 1)
            await self.save(keyword["id"], {**self.entry_of(keyword), "info_at": retry_at.isoformat()})
            return
        await self.save(keyword["id"], {**self.entry_of(keyword), **info, "info_at": datetime.now(tz=UTC).isoformat()})

    async def _choose_query_tag(self, keyword: dict[str, Any], entry: dict[str, Any]) -> None:
        """Từ khoá nhiều hashtag: chọn hashtag đem đi cào và ghi vào `entry` (query_tag + hashtag_info của nó). Không lấy được
        hashtag_info nào (lỗi, hết ngân sách) thì để nguyên: lượt này cào tạm hashtag đầu tiên, lượt sau chọn lại.

        Args:
            keyword: Từ khoá cần xử lý.
            entry: Con trỏ của hashtag, được cập nhật tại chỗ.
        """
        if keyword["id"] in self.unchosen:
            return

        def take() -> bool:
            """Xin một request từ ngân sách của lượt."""

            if not self.spend.take():
                return False
            self.stats["requests"] += 1

            return True

        tags = keyword_hashtags(keyword["keyword"])
        tag, info = await choose_query_tag(self.client, self.pacer, self.api_key, tags, take)

        if not info:
            self.unchosen.add(keyword["id"])
            return
        apply_query_tag(entry, tags, tag, info)
        entry["info_at"] = datetime.now(tz=UTC).isoformat()

    async def fetch(
        self, keyword: dict[str, Any], cursor: str, hashtag_id: str | None = None
    ) -> tuple[list[dict[str, Any]], str | None, str | None] | None:
        """Một trang video của hashtag, đã map và publish lên Kafka; None khi trang lỗi (lượt sau thử lại đúng trang đó).

        Args:
            keyword: Từ khoá cần xử lý.
            cursor: Con trỏ để tiếp tục từ lần đọc trước.
            hashtag_id: Mã định danh của `hashtag` (mặc định `None`).
        """

        entry = self.entries.get(keyword["id"]) or self.entry_of(keyword)
        tag = query_hashtag(str(keyword["keyword"]), entry.get("query_tag"))

        try:
            videos, next_cursor, hashtag_id = await fetch_page(
                self.client, self.pacer, self.api_key, tag, cursor, hashtag_id
            )
        except OmarStop:
            raise
        except Exception as exc:  # noqa: BLE001 - một trang lỗi: để lượt sau thử lại đúng trang đó
            self.stats["failed"] += 1
            logger.warning("omar_page_failed", hashtag=keyword["keyword"], cursor=cursor, error=exc)
            return None
        self.stats["requests"] += 1
        mapped = []

        for raw_video in keep_matching_videos(str(keyword["keyword"]), videos, self.stats):
            video = map_video(raw_video)
            if video is not None:
                mapped.append(video)
        self.stats["videos"] += len(mapped)
        await count_cooccur(str(keyword["keyword"]), keyword["id"], mapped)
        await publish_videos(mapped, keyword["id"], self.stats)

        return videos, next_cursor, hashtag_id

    async def run_comments(self, comment_budget: Budget, workers: int) -> None:
        """Bình luận (comments) chạy SONG SONG với phần hashtag; lỗi ở đây không chặn phần hashtag."""

        try:
            await comments.process_queue(
                self.client, self.pacer, self.api_key, comment_budget, self.stats, self.should_stop, workers=workers
            )
        except OmarStop as exc:
            self.halt(exc)
        except Exception as exc:  # noqa: BLE001 - phần bình luận lỗi không chặn phần hashtag
            logger.error("omar_comments_failed", error=exc)

    # cào từng trang

    def _entry_for_crawl(self, keyword_id: str) -> dict[str, Any]:
        """Con trỏ của hashtag trong lượt này; hashtag đã xong và đến hạn cào lại thì bắt đầu từ đầu (giữ số liệu hashtag_info).

        Args:
            keyword_id: Mã định danh từ khoá.
        """
        entry = self.entries.get(keyword_id)

        if entry is None:
            entry = self.state.get(keyword_id) or {}
            if entry.get("done_at"):
                kept_entry = {}
                for field_name in RESET_KEEP:
                    if field_name in entry:
                        kept_entry[field_name] = entry[field_name]
                entry = kept_entry
            entry.setdefault("started_at", self.now.isoformat())
            self.entries[keyword_id] = entry

        return entry

    async def crawl_page(self, keyword: dict[str, Any]) -> float | None:
        """MỘT trang của hashtag `keyword` (cào tới hết bằng nhiều lần gọi xen kẽ với hashtag khác - run_round_robin). Trả về
        số giây chờ trước trang kế, hoặc None khi hashtag xong / để đó tới lượt sau / hết ngân sách. Con trỏ lưu sau mỗi
        trang nên lượt sau đi tiếp.

        Args:
            keyword: Từ khoá cần xử lý.
        """
        keyword_id = keyword["id"]

        if keyword_id in manual_running:
            return None  # đang được cào riêng (crawl_hashtag_now)
        entry = self._entry_for_crawl(keyword_id)

        if is_multi_hashtag(keyword["keyword"]) and not entry.get("query_tag") and not self.should_stop():
            try:
                await self._choose_query_tag(keyword, entry)
            except OmarStop as exc:
                self.halt(exc)
                return None

        if self.should_stop() or not self.spend.take():
            return None
        cursor = entry.get("cursor") or "0"

        try:
            result = await self.fetch(keyword, cursor, entry.get("hashtag_id"))
        except OmarStop as exc:
            self.halt(exc)
            return None
        ever_done = bool(self.entry_of(keyword).get("done_at"))  # đã từng cào xong: có thật, chỉ lỗi tạm

        if result is None and cursor == "0" and not entry.get("pages") and not ever_done:
            # Trang 1 lỗi (sau các lần thử lại trong omar_get) ở hashtag chưa từng lấy được trang nào: hashtag không
            # có trên TikTok (Omar trả 424 - biến thể AI tự đặt như #ChiChiEmEm32026). Bỏ qua, kiểm tra lại sau
            # settings.omar_missing_recheck_hours giờ (phim sắp chiếu có thể có hashtag sau).
            entry["missing_at"] = datetime.now(tz=UTC).isoformat()
            self.stats["missing"] = int(self.stats.get("missing") or 0) + 1
            await self.save(keyword_id, entry)
            return None

        if result is None:
            # Trang lỗi (sau các lần thử lại trong omar_get): thử lại đúng trang đó sau một lúc, xen các hashtag khác.
            self.failures[keyword_id] = self.failures.get(keyword_id, 0) + 1
            if self.failures[keyword_id] >= MAX_PAGE_FAILURES:
                return None
            return 30.0 * self.failures[keyword_id]
        self.failures[keyword_id] = 0
        entry.pop("missing_at", None)
        videos, next_cursor, hashtag_id = result

        if hashtag_id:
            entry["hashtag_id"] = hashtag_id

        if not videos and cursor != "0":
            wait = await self._handle_empty_page(keyword, keyword_id, entry, cursor, next_cursor)
            if wait is not _CONTINUE:
                return wait
        self.empty_tries[keyword_id] = 0
        entry["pages"] = int(entry.get("pages") or 0) + 1

        if videos:
            entry.pop("stalls", None)

        if videos:
            empty = 0
        else:
            empty = int(entry.get("empty") or 0) + 1

        if next_cursor is None or empty >= _MAX_EMPTY_PAGES:
            entry.update(cursor=None, empty=0, stalls=0, done_at=datetime.now(tz=UTC).isoformat(), fresh_at=None)
            self.stats["finished"] += 1
            logger.info("omar_hashtag_finished", hashtag=keyword["keyword"], pages=entry["pages"])
            await self.save(keyword_id, entry)
            return None
        entry.update(cursor=next_cursor, empty=empty)
        await self.save(keyword_id, entry)

        return _KEYWORD_GAP_SECONDS

    async def _handle_empty_page(
        self, keyword: dict[str, Any], keyword_id: str, entry: dict[str, Any], cursor: str, next_cursor: str | None
    ) -> Any:
        """Trang rỗng giữa chừng: thường chỉ bị giới hạn tạm thời - chờ vài phút rồi gọi lại đúng cursor. Trả về số giây chờ,
        None (để đó tới lượt sau) hoặc _CONTINUE (coi như trang bình thường)."""
        self.empty_tries[keyword_id] = self.empty_tries.get(keyword_id, 0) + 1

        if self.empty_tries[keyword_id] <= _EMPTY_RETRIES:
            self.stats["empty_retries"] = int(self.stats.get("empty_retries") or 0) + 1
            return _EMPTY_RETRY_SECONDS * self.empty_tries[keyword_id]

        if next_cursor is None:
            # Vẫn rỗng: để đó (giữ cursor, lượt sau gọi lại); _MAX_STALL_ROUNDS lượt liền thì coi là đã hết.
            entry["stalls"] = int(entry.get("stalls") or 0) + 1
            if entry["stalls"] < _MAX_STALL_ROUNDS:
                self.stats["stalled"] = int(self.stats.get("stalled") or 0) + 1
                logger.info("omar_hashtag_stalled", hashtag=keyword["keyword"], cursor=cursor, stalls=entry["stalls"])
                await self.save(keyword_id, entry)
                return None

        return _CONTINUE

    # các pha của lượt

    def is_new_day(self) -> bool:
        """Lượt đã chạy qua nửa đêm VN so với lúc lập danh sách chưa. Trả về True/False."""

        return vn_day(_now_utc()) != self.plan_day

    async def replan(
        self, deep: list[dict[str, Any]], fresh: list[dict[str, Any]], stale_info: list[dict[str, Any]]
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
        """Sang ngày VN mới giữa lượt: đọc lại danh sách hashtag đang bật và lập lại kế hoạch với ngày mới - hashtag xong hôm qua
        (kể cả trong chính lượt này) tới hạn cào lại được thêm vào, hashtag đang dở vẫn đi tiếp từ con trỏ đã lưu. Không
        đọc được danh sách mới thì dùng danh sách cũ.

        Args:
            deep: Danh sách cần cào hiện tại (giữ lại nếu lập lại kế hoạch lỗi).
            fresh: Danh sách cào lại hiện tại.
            stale_info: Danh sách làm mới hashtag_info hiện tại.
        """
        self.now = _now_utc()
        self.plan_day = vn_day(self.now)
        self.missing_before = (self.now - timedelta(hours=settings.omar_missing_recheck_hours)).isoformat()
        self.recrawl_gap_before = (self.now - timedelta(hours=settings.omar_recrawl_min_hours)).isoformat()
        self.info_before = (self.now - timedelta(days=settings.omar_hashtag_info_days)).isoformat()
        # Con trỏ trong bộ nhớ của hashtag đã xong phải bỏ để crawl_page đọc lại từ state và bắt đầu từ đầu.
        self.entries.clear()

        try:
            self.keywords = await _enabled_hashtags()
            self.priority = await _movie_priority()
        except Exception as exc:  # noqa: BLE001 - dùng lại danh sách và độ ưu tiên cũ
            logger.warning("omar_round_replan_failed", error=exc)

            return deep, fresh, stale_info

        return self.plan_keywords(self.keywords, self.priority)

    async def refresh_stale_info(self, stale_info: list[dict[str, Any]]) -> None:
        """Làm mới hashtag_info trên tối đa settings.omar_concurrency worker song song - mỗi hashtag chỉ ở một worker."""
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()

        for keyword in stale_info:
            queue.put_nowait(keyword)

        async def worker() -> None:
            while not queue.empty() and not self.should_stop() and not self.spend.exhausted:
                keyword = queue.get_nowait()
                try:
                    await self.refresh_info(keyword)
                except OmarStop as exc:
                    self.halt(exc)

        await asyncio.gather(*(worker() for _ in range(max(1, min(settings.omar_concurrency, len(stale_info))))))

    async def run(
        self,
        *,
        deep: list[dict[str, Any]],
        fresh: list[dict[str, Any]],
        stale_info: list[dict[str, Any]],
        workers: int,
        comment_budget: Budget,
    ) -> None:
        """Hashtag và bình luận chạy SONG SONG (19/11/2026: người vận hành muốn hashtag cào lại mỗi ngày mà không đợi bình luận
        xong). Số worker chia đôi để tổng request đồng thời vẫn bằng `workers`; nhịp mỗi phút do chung một Pacer nên không vượt
        giới hạn của gói, bình luận bị chặn ở omar_comments_budget_share nên không nuốt hết ngân sách hashtag."""
        self.stats["keywords"] = len(deep)
        self.stats["concurrency"] = workers

        def stop_or_spent() -> bool:
            """Dừng `or_spent`."""
            return self.should_stop() or self.spend.exhausted

        def stop_spent_or_new_day() -> bool:
            """Dừng pha hashtag để lập lại danh sách: lượt cần dừng, hết ngân sách hoặc đã sang ngày VN mới."""

            return stop_or_spent() or self.is_new_day()

        comment_workers = max(1, workers // 2)

        async def crawl_deep() -> None:
            """Cào các hashtag cần cào; qua nửa đêm VN thì lập lại danh sách rồi cào tiếp phần mới tới hạn."""
            nonlocal deep, fresh, stale_info
            planned = set()

            for keyword in deep:
                planned.add(keyword["id"])

            while True:
                await run_round_robin(
                    deep, self.crawl_page, workers=max(1, workers - comment_workers), should_stop=stop_spent_or_new_day
                )

                if stop_or_spent() or not self.is_new_day():
                    return
                deep, fresh, stale_info = await self.replan(deep, fresh, stale_info)
                added = 0

                for keyword in deep:
                    if keyword["id"] not in planned:
                        planned.add(keyword["id"])
                        added += 1
                self.stats["keywords"] = int(self.stats.get("keywords") or 0) + added
                self.stats["replans"] = int(self.stats.get("replans") or 0) + 1
                logger.info("omar_round_replanned", day=self.plan_day, added=added, remaining=len(deep))

        await asyncio.gather(crawl_deep(), self.run_comments(comment_budget, comment_workers))
        # Còn ngân sách: cào lại TỪ ĐẦU các hashtag đã xong lâu nhất (crawl tự đặt lại con trỏ khi có done_at) - bắt video
        # mới và cập nhật tương tác thay vì để hạn mức ngày bỏ phí.
        self.stats["recrawl_keywords"] = len(fresh)

        if not self.spend.exhausted and not self.should_stop():
            self.entries.clear()  # cào lại từ đầu: crawl_page tự đặt lại con trỏ khi có done_at
            await run_round_robin(fresh, self.crawl_page, workers=workers, should_stop=stop_or_spent)

        if stale_info and not self.should_stop():
            await self.refresh_stale_info(stale_info)


async def _load_state(redis: Any) -> dict[str, dict[str, Any]]:
    """Con trỏ và thông tin từng hashtag đã lưu trong Redis (omar:hashtag_state); bản ghi hỏng bị bỏ qua.

    Args:
        redis: Client Redis dùng cho thao tác.
    """
    state: dict[str, dict[str, Any]] = {}

    for key, value in (await redis.hgetall(STATE_KEY) or {}).items():
        parsed = loads_or_none(value, source="omar_hashtag_state")

        if parsed is None:
            continue

        if isinstance(key, bytes):
            state[key.decode()] = parsed
        else:
            state[key] = parsed

    return state


class _BudgetPlan:
    """Kết quả lập ngân sách của một lượt: số request được dùng, mốc reset hạn mức ngày, nhịp mỗi phút, số worker."""

    def __init__(
        self, budget: int, reset_at: datetime | None, per_minute: int, workers: int, day_remaining: Any
    ) -> None:
        """Khởi tạo `_BudgetPlan`."""
        self.budget = budget
        self.reset_at = reset_at
        self.per_minute = per_minute
        self.workers = workers
        self.day_remaining = day_remaining


async def _enabled_hashtags() -> list[dict[str, Any]]:
    """Từ khoá TikTok đang bật dạng hashtag (bắt đầu bằng "#") - chỉ những từ khoá này cào được bằng Omar hashtag."""
    keywords = []

    for enabled_keyword in await get_enabled_keywords(platform="tiktok"):
        if str(enabled_keyword["keyword"]).startswith("#"):
            keywords.append(enabled_keyword)

    return keywords


async def _plan_budget_for_round(api_key: str, client: httpx.AsyncClient, stats: dict[str, Any]) -> _BudgetPlan:
    """Đọc hạn mức Omar còn lại và các giới hạn người dùng đặt, rồi tính ngân sách của lượt (ghi budget và per_minute vào stats)."""
    usage = await fetch_usage(api_key, client)
    # Tổng request mỗi ngày và số request đồng thời người dùng đặt ở tab Omar (0 = theo gói / settings.omar_concurrency).
    limits = await omar_limits()
    daily_cap = limits["daily_requests"]
    workers = limits["concurrency"] or settings.omar_concurrency
    day = (usage or {}).get("day") or {}
    per_minute = int(((usage or {}).get("minute") or {}).get("limit") or 0) or settings.omar_requests_per_minute
    hour_cap = per_minute * 55

    if settings.omar_requests_per_hour > 0:
        hour_cap = min(hour_cap, settings.omar_requests_per_hour)
    budget, resets_in = plan_budget(day, daily_cap=daily_cap, reserve=settings.omar_daily_reserve, hour_cap=hour_cap)
    reset_at = None

    if resets_in is not None:
        reset_at = datetime.now(tz=UTC) + timedelta(seconds=resets_in)
    stats["budget"] = budget
    cap = await omar_requests_cap()

    if cap > 0:
        stats["per_minute"] = min(per_minute, cap)
    else:
        stats["per_minute"] = per_minute

    return _BudgetPlan(budget, reset_at, per_minute, workers, day.get("remaining"))


async def run_omar_round(live: dict[str, Any] | None = None) -> dict[str, Any]:
    """Một lượt mỗi giờ: settings.omar_concurrency worker, mỗi worker cào một hashtag TỚI HẾT video rồi nhận hashtag kế
    (hashtag chưa bắt đầu đứng đầu hàng), tới khi hết ngân sách. Con trỏ mỗi hashtag lưu trong
    Redis sau mỗi trang, lượt sau / hôm sau đi tiếp; cào tới has_more = false thì xong, cào lại từ đầu sau
    settings.omar_recrawl_days NGÀY LỊCH VN (mặc định 1: hashtag xong hôm qua thì hôm nay được cào lại, cùng hàng ưu tiên với
    hashtag đang cào, chạy song song với bình luận; lượt chạy qua nửa đêm VN thì lập lại danh sách), hoặc sớm hơn khi lượt còn ngân sách dư (hashtag xong lâu nhất trước).

    Ngân sách: CHẠY LIÊN TỤC - toàn bộ hạn mức ngày tự đặt còn lại (omar_daily_requests, trừ settings.omar_daily_reserve) dùng
    ngay trong lượt, hết thì chờ reset / key mới (key đọc lại từ D1 mỗi lượt).
    Nhịp gọi cũng theo giới hạn mỗi phút của gói - nâng gói Omar thì tự chạy nhanh/nhiều hơn."""
    api_key = await omar_api_key()

    if live is not None:
        stats: dict[str, Any] = live
    else:
        stats = {}
    stats.update(keywords=0, requests=0, videos=0, published=0, skipped_seen=0, failed=0, finished=0)

    if not api_key:
        logger.info("omar_round_skipped_no_key")

        return {**stats, "skipped": "no_key"}
    keywords = await _enabled_hashtags()

    if not keywords:
        return {**stats, "skipped": "no_keywords"}

    redis = get_redis_client()
    state = await _load_state(redis)
    now = _now_utc()

    async with httpx.AsyncClient(timeout=httpx.Timeout(60.0)) as client:
        plan = await _plan_budget_for_round(api_key, client, stats)

        if plan.budget <= 0:
            logger.info("omar_round_no_budget", remaining=plan.day_remaining)
            if plan.reset_at is not None:
                await set_pause("quota", plan.reset_at + timedelta(seconds=RESUME_SLACK_SECONDS))
            return {**stats, "skipped": "no_budget"}
        spend = Budget(plan.budget)
        # Bình luận chạy SONG SONG với phần hashtag cần cào, tối đa settings.omar_comments_budget_share ngân sách, và TRƯỚC phần
        # cào lại bằng ngân sách dư (phần đó dùng hết hạn mức còn lại nên đặt sau thì bình luận không bao giờ tới lượt).
        comment_budget = Budget(int(plan.budget * settings.omar_comments_budget_share), parent=spend)
        omar_round = _OmarRound(
            client=client,
            api_key=api_key,
            redis=redis,
            state=state,
            stats=stats,
            pacer=Pacer(plan.per_minute),
            spend=spend,
            now=now,
        )
        priority = await _movie_priority()
        omar_round.keywords = keywords
        omar_round.priority = priority
        deep, fresh, stale_info = omar_round.plan_keywords(keywords, priority)
        await omar_round.run(
            deep=deep, fresh=fresh, stale_info=stale_info, workers=plan.workers, comment_budget=comment_budget
        )

    pending = 0

    # Lượt có thể đã lập lại danh sách khi sang ngày VN mới nên đếm trên danh sách cuối cùng.
    keywords = omar_round.keywords

    for keyword in keywords:
        if omar_round.todo(keyword):
            pending += 1
    stats["pending_keywords"] = pending

    if not _stop_requested:
        try:
            await pause_after_round(stats, api_key, plan.reset_at, spend.exhausted)
        except Exception as exc:  # noqa: BLE001 - không ghi được thì lượt sau tự kiểm tra hạn mức như trước
            logger.warning("omar_pause_save_failed", error=exc)

    if _stop_requested:
        stats["stopped"] = "manual_stop"
    logger.info("omar_round_finished", total_keywords=len(keywords), **stats)

    return {**stats, "pending_keywords": pending}

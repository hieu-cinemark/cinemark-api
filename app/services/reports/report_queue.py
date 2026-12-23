"""Hàng đợi bền (Redis) cho việc tạo report Social Topic (nút "Tạo report", `POST /movies/{id}/generate-report`).

API chỉ xếp job vào hàng đợi rồi trả về ngay; tiến trình `cinemark-scheduler` (nhịp `report_jobs_tick` ở
app/workers/scheduler/ops.py) lấy job ra chạy, nên API restart/deploy giữa chừng không làm mất job.

Key Redis (tiền tố REDIS_KEY_PREFIX):
- `report_job:{movie_id}`  hash trạng thái: status, error, queued_at, started_at, finished_at, attempts, lease_until,
  run_id (giây epoch, chuỗi rỗng = chưa có). queued/running sống 24 giờ, done/failed sống FINISHED_TTL_SECONDS.
- `report_jobs:queue`      list movie_id đang chờ (RPUSH vào, LPOP ra).
- `report_jobs:active`     set movie_id đang queued hoặc running, để nhịp scheduler dọn job hết lease / job queued mồ côi.
- `report_jobs:enqueue_lock:{movie_id}`  khoá ngắn chống hai lần bấm đồng thời cùng xếp một phim.

Mọi bước đổi trạng thái là một transaction WATCH/MULTI/EXEC nên nhịp scheduler bị huỷ giữa chừng (timeout 25 giây) không
để lại job nửa vời. Mỗi lần chạy có `run_id` ghi lúc lấy job: lượt chạy cũ (đã hết lease, đã bị xếp lại) không ghi đè
được trạng thái của lượt chạy mới.

Job running có lease; hết lease mà chưa xong (scheduler chết/restart) thì được xếp lại nếu attempts < MAX_ATTEMPTS,
ngược lại đánh dấu failed. Thời gian chạy tối đa của một lượt (RUN_TIMEOUT_SECONDS) luôn ngắn hơn lease.
"""

from __future__ import annotations

import asyncio
import re
import time
import uuid
from collections.abc import Awaitable, Callable
from typing import Any, Literal

from redis.exceptions import WatchError

from app.ai.tasks.report import begin_provider_error_capture, get_last_provider_error
from app.clients.databases.redis import REDIS_KEY_PREFIX, get_redis_client
from app.core.locks import acquire_redis_lock, release_redis_lock
from app.core.logging import get_logger
from app.services.reports.social_topic import ReportResult, generate_report_for_movie, get_movie_for_report

logger = get_logger(__name__)

JobStatus = Literal["queued", "running", "done", "failed"]

QUEUE_KEY = f"{REDIS_KEY_PREFIX}report_jobs:queue"
ACTIVE_SET_KEY = f"{REDIS_KEY_PREFIX}report_jobs:active"

# Job done/failed sống bao lâu để dashboard hỏi định kỳ còn thấy trạng thái cuối. Dashboard báo toast mỗi lần mở trang
# với job done/failed còn tồn tại nên không để quá lâu.
FINISHED_TTL_SECONDS = 3600
# Job queued/running cũng có TTL rộng để không bao giờ kẹt vĩnh viễn nếu mọi cơ chế dọn đều hỏng.
ACTIVE_TTL_SECONDS = 24 * 3600
# Lease của job đang chạy: một lượt đầy đủ khoảng 13 phút, dư thêm cho lúc AI chậm.
LEASE_SECONDS = 25 * 60
# Thời gian chạy tối đa của một lượt: ngắn hơn lease để lượt cũ luôn tự dừng trước khi bị coi là hết lease.
RUN_TIMEOUT_SECONDS = LEASE_SECONDS - 120
# Số lần tối đa một job được chạy (lần đầu + một lần chạy lại sau khi hết lease).
MAX_ATTEMPTS = 2
# Job queued lâu hơn mức này mà không nằm trong list (mất lệnh rpush) thì được xếp lại.
ORPHAN_QUEUED_SECONDS = 600
# Khoá chống hai lần bấm đồng thời: chỉ cần sống đủ lâu cho một lượt kiểm tra + ghi.
ENQUEUE_LOCK_SECONDS = 10
# Số lần thử lại transaction khi key bị đổi giữa WATCH và EXEC.
TRANSACTION_RETRIES = 5
# Độ dài tối đa của câu lỗi lưu lại và trả cho dashboard.
MAX_ERROR_CHARS = 200

_URL_PATTERN = re.compile(r"https?://\S+")
_KEY_PREFIX_PATTERN = re.compile(r"\b(?:sk|pk|key|token)[-_][A-Za-z0-9_-]{6,}", re.IGNORECASE)
_BEARER_PATTERN = re.compile(r"Bearer\s+\S+", re.IGNORECASE)
_REQUEST_ID_PATTERN = re.compile(r"\breq(?:uest)?[_-][A-Za-z0-9_-]+", re.IGNORECASE)
_LONG_TOKEN_PATTERN = re.compile(r"[A-Za-z0-9_-]{24,}")


def job_key(movie_id: str) -> str:
    return f"{REDIS_KEY_PREFIX}report_job:{movie_id}"


def _lock_key(movie_id: str) -> str:
    return f"{REDIS_KEY_PREFIX}report_jobs:enqueue_lock:{movie_id}"


def _redact_long_token(match: re.Match[str]) -> str:
    """Token dài có chứa chữ số (khoá API, request id, uuid) thì che; tên mã lỗi thuần chữ giữ nguyên."""

    token = match.group(0)

    for character in token:
        if character.isdigit():
            return "[redacted]"

    return token


def sanitize_error(text: str) -> str:
    """Làm sạch câu lỗi trước khi lưu: giữ tên lớp lỗi, mã HTTP và mã/thông điệp ngắn của nhà cung cấp; bỏ URL, request id,
    thứ giống khoá API; gộp khoảng trắng và cắt còn MAX_ERROR_CHARS.

    Args:
        text: Văn bản đầu vào.
    """

    cleaned = _URL_PATTERN.sub("[url]", str(text))
    cleaned = _BEARER_PATTERN.sub("Bearer [redacted]", cleaned)
    cleaned = _KEY_PREFIX_PATTERN.sub("[redacted]", cleaned)
    cleaned = _REQUEST_ID_PATTERN.sub("[request-id]", cleaned)
    cleaned = _LONG_TOKEN_PATTERN.sub(_redact_long_token, cleaned)
    cleaned = " ".join(cleaned.split())

    if len(cleaned) <= MAX_ERROR_CHARS:
        return cleaned

    return cleaned[: MAX_ERROR_CHARS - 3] + "..."


def _number(value: Any) -> float:
    if value is None or value == "":
        return 0.0

    try:
        return float(value)
    except ValueError:
        return 0.0


async def get_report_job(movie_id: str) -> dict[str, Any] | None:
    """None nếu chưa từng có job cho phim này (hoặc đã hết hạn) - dashboard coi đó là "không có gì để hiện".

    Args:
        movie_id: Mã định danh phim.
    """

    data = await get_redis_client().hgetall(job_key(movie_id))

    if not data:
        return None

    return _job_from_hash(movie_id, data)


def _job_from_hash(movie_id: str, data: dict[str, str]) -> dict[str, Any]:
    return {
        "movie_id": movie_id,
        "status": data.get("status", ""),
        "error": data.get("error") or None,
        "queued_at": _number(data.get("queued_at")),
        "started_at": _number(data.get("started_at")),
        "finished_at": _number(data.get("finished_at")),
        "attempts": int(_number(data.get("attempts"))),
        "lease_until": _number(data.get("lease_until")),
        "run_id": data.get("run_id") or "",
    }


PlanResult = Callable[[Any], None] | None


async def _transaction(watch_keys: list[str], plan: Callable[[Any], Awaitable[PlanResult]]) -> bool:
    """WATCH các key, cho `plan` đọc (lệnh chạy ngay) rồi trả hàm xếp lệnh ghi; các lệnh ghi chạy trong một MULTI/EXEC.

    Trả False nếu plan không muốn ghi gì (trả None). Key bị đổi giữa chừng thì thử lại cả plan."""

    redis = get_redis_client()

    for _attempt in range(TRANSACTION_RETRIES):
        async with redis.pipeline(transaction=True) as pipe:
            try:
                await pipe.watch(*watch_keys)
                queue_writes = await plan(pipe)

                if queue_writes is None:
                    await pipe.unwatch()

                    return False
                pipe.multi()
                queue_writes(pipe)
                await pipe.execute()

                return True
            except WatchError:  # key bị đổi giữa WATCH và EXEC: đọc lại và thử lại toàn bộ lượt
                continue

    raise RuntimeError("Giao dịch của tác vụ báo cáo tiếp tục bị xung đột")


async def enqueue_report_job(movie_id: str) -> dict[str, Any]:
    """Idempotent: phim đang queued/running thì trả job hiện có, không xếp thêm - bấm đúp không được để hai lượt
    generate_report_for_movie đua nhau trên cùng một dòng social_topic_reports.

    Args:
        movie_id: Mã định danh phim.
    """

    lock_token = await acquire_redis_lock(_lock_key(movie_id), ENQUEUE_LOCK_SECONDS)

    if lock_token is None:
        # Một request khác đang xếp đúng phim này: không xếp thêm, trả trạng thái hiện có (hoặc "queued" nếu chưa kịp ghi).
        existing = await get_report_job(movie_id)

        if existing is not None:
            return existing

        return {"movie_id": movie_id, "status": "queued", "error": None, "attempts": 0, "run_id": ""}

    outcome: dict[str, Any] = {}

    async def plan(pipe: Any) -> PlanResult:
        data = await pipe.hgetall(job_key(movie_id))

        if data and data.get("status") in ("queued", "running"):
            outcome["existing"] = _job_from_hash(movie_id, data)

            return None

        def queue_writes(pipe_in_multi: Any) -> None:
            """Xếp hàng `writes`."""
            pipe_in_multi.hset(
                job_key(movie_id),
                mapping={
                    "status": "queued",
                    "error": "",
                    "queued_at": str(time.time()),
                    "started_at": "",
                    "finished_at": "",
                    "attempts": "0",
                    "lease_until": "",
                    "run_id": "",
                },
            )
            pipe_in_multi.expire(job_key(movie_id), ACTIVE_TTL_SECONDS)
            pipe_in_multi.rpush(QUEUE_KEY, movie_id)
            pipe_in_multi.sadd(ACTIVE_SET_KEY, movie_id)

        return queue_writes

    try:
        wrote = await _transaction([job_key(movie_id)], plan)
    finally:
        await release_redis_lock(_lock_key(movie_id), lock_token)

    if not wrote:
        return outcome["existing"]
    logger.info("report_job_enqueued", movie_id=movie_id)
    job = await get_report_job(movie_id)
    assert job is not None

    return job


async def _mark_finished(movie_id: str, run_id: str, status: JobStatus, error: str) -> bool:
    """Ghi done/failed, chỉ khi job vẫn thuộc lượt chạy `run_id` (lượt cũ không ghi đè lượt mới). True nếu đã ghi.

    Args:
        movie_id: Mã định danh phim.
        run_id: Mã định danh lượt chạy.
        status: Trạng thái cần xử lý.
        error: Lỗi gặp trong quá trình xử lý.
    """

    async def plan(pipe: Any) -> PlanResult:
        data = await pipe.hgetall(job_key(movie_id))

        if not data or data.get("run_id", "") != run_id or data.get("status") != "running":
            return None

        def queue_writes(pipe_in_multi: Any) -> None:
            """Xếp hàng `writes`."""
            pipe_in_multi.hset(
                job_key(movie_id),
                mapping={
                    "status": status,
                    "error": sanitize_error(error) if error else "",
                    "finished_at": str(time.time()),
                    "lease_until": "",
                },
            )
            pipe_in_multi.expire(job_key(movie_id), FINISHED_TTL_SECONDS)
            pipe_in_multi.srem(ACTIVE_SET_KEY, movie_id)

        return queue_writes

    return await _transaction([job_key(movie_id)], plan)


async def _release_job(movie_id: str, run_id: str, *, expired_before: float | None, count_attempt: bool) -> bool:
    """Trả job đang running về hàng đợi (hoặc failed nếu đã hết lượt chạy), chỉ khi còn đúng `run_id`.

    `expired_before` != None: chỉ làm khi lease đã hết hạn tại thời điểm đó (đường dọn của scheduler). `count_attempt`
    False (scheduler tắt êm): không tính lượt chạy bị ngắt vào attempts."""

    gave_up = {"value": False}

    async def plan(pipe: Any) -> PlanResult:
        data = await pipe.hgetall(job_key(movie_id))

        if not data or data.get("status") != "running" or data.get("run_id", "") != run_id:
            return None

        if expired_before is not None and _number(data.get("lease_until")) > expired_before:
            return None
        attempts = int(_number(data.get("attempts")))

        if not count_attempt:
            attempts = max(0, attempts - 1)
        give_up = count_attempt and attempts >= MAX_ATTEMPTS

        def queue_writes(pipe_in_multi: Any) -> None:
            """Xếp hàng `writes`."""
            if give_up:
                pipe_in_multi.hset(
                    job_key(movie_id),
                    mapping={
                        "status": "failed",
                        "error": "lease_expired_too_many_attempts",
                        "finished_at": str(time.time()),
                        "lease_until": "",
                    },
                )
                pipe_in_multi.expire(job_key(movie_id), FINISHED_TTL_SECONDS)
                pipe_in_multi.srem(ACTIVE_SET_KEY, movie_id)

                return
            pipe_in_multi.hset(
                job_key(movie_id),
                mapping={"status": "queued", "lease_until": "", "run_id": "", "attempts": str(attempts)},
            )
            pipe_in_multi.expire(job_key(movie_id), ACTIVE_TTL_SECONDS)
            pipe_in_multi.rpush(QUEUE_KEY, movie_id)

        gave_up["value"] = give_up

        return queue_writes

    done = await _transaction([job_key(movie_id)], plan)

    if done and gave_up["value"]:
        logger.error("report_job_lease_expired_failed", movie_id=movie_id)
    elif done:
        logger.warning("report_job_lease_expired_requeued", movie_id=movie_id)

    return done


async def _repush_orphan(movie_id: str, now: float) -> bool:
    """Job queued quá lâu mà không nằm trong list (mất lệnh rpush): đẩy lại vào hàng đợi.

    Args:
        movie_id: Mã định danh phim.
        now: Thời điểm dùng làm mốc để tính toán.
    """

    async def plan(pipe: Any) -> PlanResult:
        data = await pipe.hgetall(job_key(movie_id))

        if not data or data.get("status") != "queued":
            return None

        if now - _number(data.get("queued_at")) < ORPHAN_QUEUED_SECONDS:
            return None

        if movie_id in await pipe.lrange(QUEUE_KEY, 0, -1):
            return None

        def queue_writes(pipe_in_multi: Any) -> None:
            """Xếp hàng `writes`."""
            pipe_in_multi.hset(job_key(movie_id), mapping={"queued_at": str(now)})
            pipe_in_multi.rpush(QUEUE_KEY, movie_id)

        return queue_writes

    return await _transaction([job_key(movie_id), QUEUE_KEY], plan)


async def _drop_stale_active(movie_id: str) -> None:
    """Bỏ movie_id khỏi set active khi job đã xong hoặc hash đã hết hạn.

    Args:
        movie_id: Mã định danh phim.
    """

    async def plan(pipe: Any) -> PlanResult:
        data = await pipe.hgetall(job_key(movie_id))

        if data and data.get("status") in ("queued", "running"):
            return None

        def queue_writes(pipe_in_multi: Any) -> None:
            """Xếp hàng `writes`."""
            pipe_in_multi.srem(ACTIVE_SET_KEY, movie_id)

        return queue_writes

    await _transaction([job_key(movie_id)], plan)


async def _recover_jobs(now: float) -> bool:
    """Dọn các job active: xếp lại job running hết lease (hoặc failed nếu hết lượt), đẩy lại job queued mồ côi.

    Trả True nếu vẫn còn job running với lease còn hạn (đang bận, chưa được lấy job mới).

    Args:
        now: Thời điểm dùng làm mốc để tính toán.
    """

    redis = get_redis_client()
    busy = False

    for movie_id in sorted(await redis.smembers(ACTIVE_SET_KEY)):
        job = await get_report_job(movie_id)

        if job is None or job["status"] not in ("queued", "running"):
            await _drop_stale_active(movie_id)
            continue

        if job["status"] == "queued":
            if await _repush_orphan(movie_id, now):
                logger.warning("report_job_orphan_requeued", movie_id=movie_id)
            continue

        if job["lease_until"] > now:
            busy = True
            continue

        if not await _release_job(movie_id, job["run_id"], expired_before=now, count_attempt=True):
            # Lượt chạy vừa kịp ghi kết quả hoặc gia hạn: xem lại ở nhịp sau.
            busy = True

    return busy


async def _take_once(current: float) -> dict[str, Any]:
    """Một lượt lấy đầu hàng đợi (xem take_next_job). Trả dict: `empty` khi hết job, hoặc movie_id/usable/run_id."""

    outcome: dict[str, Any] = {}

    async def plan(pipe: Any) -> PlanResult:
        movie_id = await pipe.lindex(QUEUE_KEY, 0)

        if movie_id is None:
            outcome["empty"] = True

            return None
        await pipe.watch(job_key(movie_id))
        data = await pipe.hgetall(job_key(movie_id))
        attempts = int(_number(data.get("attempts"))) if data else 0
        usable = bool(data) and data.get("status") == "queued"
        run_id = uuid.uuid4().hex
        outcome["empty"] = False
        outcome["movie_id"] = movie_id
        outcome["usable"] = usable
        outcome["run_id"] = run_id

        def queue_writes(pipe_in_multi: Any) -> None:
            # Job không còn ở trạng thái queued (hash hết hạn, đã xong) thì chỉ bỏ nó khỏi list.
            """Xếp hàng `writes`."""
            pipe_in_multi.lpop(QUEUE_KEY)

            if not usable:
                return
            pipe_in_multi.hset(
                job_key(movie_id),
                mapping={
                    "status": "running",
                    "error": "",
                    "started_at": str(current),
                    "finished_at": "",
                    "attempts": str(attempts + 1),
                    "lease_until": str(current + LEASE_SECONDS),
                    "run_id": run_id,
                },
            )
            pipe_in_multi.expire(job_key(movie_id), ACTIVE_TTL_SECONDS)
            pipe_in_multi.sadd(ACTIVE_SET_KEY, movie_id)

        return queue_writes

    await _transaction([QUEUE_KEY], plan)

    return outcome


async def take_next_job(now: float | None = None) -> tuple[str, str] | None:
    """Lấy một job chờ để chạy, đặt nó sang running kèm lease và run_id mới; trả (movie_id, run_id), None nếu không có
    việc hoặc đang bận. Lấy job (pop + đổi trạng thái + vào set active) là một transaction nên bị huỷ giữa chừng không mất job.

    Tối đa một report chạy cùng lúc: còn job running chưa hết lease thì không lấy thêm.

    Args:
        now: Thời điểm dùng làm mốc để tính toán (mặc định `None`).
    """

    current = time.time() if now is None else now

    if await _recover_jobs(current):
        return None

    while True:
        outcome = await _take_once(current)

        if outcome.get("empty"):
            return None

        if outcome["usable"]:
            return outcome["movie_id"], outcome["run_id"]


def _describe_failure(result: ReportResult) -> str:
    """Câu lỗi cho kết quả không phải "generated"; kèm lỗi nhà cung cấp AI gần nhất nếu có."""

    provider_error = get_last_provider_error()

    if provider_error:
        return f"{result}: {provider_error}"

    return result


async def run_report_job(movie_id: str, run_id: str) -> None:
    """Chạy một job đã được take_next_job đặt sang running, rồi ghi done/failed (kèm lỗi thật nếu có).

    Mọi lần ghi trạng thái đều kèm run_id: nếu job đã bị xếp lại cho lượt khác thì lượt này không ghi đè.

    Args:
        movie_id: Mã định danh phim.
        run_id: Mã định danh lượt chạy.
    """

    begin_provider_error_capture()

    try:
        movie = await get_movie_for_report(movie_id)

        if movie is None:
            await _mark_finished(movie_id, run_id, "failed", "movie_not_found")

            return

        result = await asyncio.wait_for(generate_report_for_movie(movie), timeout=RUN_TIMEOUT_SECONDS)

        if result == "generated":
            await _mark_finished(movie_id, run_id, "done", "")
            logger.info("report_job_done", movie_id=movie_id)
        else:
            await _mark_finished(movie_id, run_id, "failed", _describe_failure(result))
    except TimeoutError:
        logger.error("report_job_timeout", movie_id=movie_id, timeout_seconds=RUN_TIMEOUT_SECONDS)
        await _mark_finished(movie_id, run_id, "failed", f"timeout after {RUN_TIMEOUT_SECONDS} seconds")
    except asyncio.CancelledError:
        # Scheduler tắt êm: trả job về hàng đợi ngay (không tính lượt chạy) để lần khởi động sau chạy tiếp.
        await _release_job(movie_id, run_id, expired_before=None, count_attempt=False)
        raise
    except Exception as exc:  # noqa: BLE001 - mọi lỗi của lượt tạo report đều phải ghi lại thành failed
        logger.error("report_job_failed", movie_id=movie_id, error=exc)
        await _mark_finished(movie_id, run_id, "failed", f"{type(exc).__name__}: {exc}")

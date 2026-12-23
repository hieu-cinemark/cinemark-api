"""Client LLM tương thích OpenAI dùng chung cho mọi provider.

Thông tin provider (base_url, api_key, model) đọc từ bảng `ai_providers` và cache, nên đổi khoá hay thêm provider không
cần deploy. Module lo: tạo client, retry/backoff khi 429, giới hạn số lời gọi đồng thời mỗi provider, stream để tránh
gateway cắt request dài, ghi log token và parse JSON.
"""

from __future__ import annotations

import asyncio
import base64
import contextvars
import json
import random
import re
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import httpx
import openai
from openai import OpenAI

from app.core.config import settings
from app.core.logging import get_logger
from app.services.ops.ops_alerts import note_ai_wallet_error

if TYPE_CHECKING:
    from langchain_openai import ChatOpenAI

logger = get_logger(__name__)

JSON_FENCE_RE = re.compile(r"^```(?:json)?\s*|\s*```$", re.IGNORECASE | re.MULTILINE)

# Thời gian chờ tối đa (giây) và số lần thử lại mặc định của client LangChain (build_chat_model).
LLM_TIMEOUT_SECONDS = 60.0
LLM_MAX_RETRIES = 2

_PROMPT_LOG_CHARS = 2000
_CONTENT_LOG_CHARS = 4000
_MAX_RATE_LIMIT_RETRIES = 3
# Số lần thử lại thêm cho lỗi tạm thời của nhà cung cấp (mất kết nối, 5xx, APIError không mã trạng thái), tách khỏi đếm 429.
_MAX_TRANSIENT_RETRIES = 2
_RETRY_BASE_SECONDS = 2.0
# Đọc ai_providers tốn ~3 giây nên cache 60 giây.
_PROVIDER_CACHE_TTL_SECONDS = 60.0
# Token cộng thêm vào max_tokens của tác vụ khi provider là model suy luận (có reasoning_effort) - đủ cho mức minimal/low
# (đo 16/11/2026: 90-300 token nghĩ cho một câu trả lời ngắn).
REASONING_TOKEN_HEADROOM = 1500

# Token của lần call_ai() gần nhất trong task asyncio hiện tại (ContextVar), để bên gọi tính chi phí.
last_call_usage: contextvars.ContextVar[AIUsage | None] = contextvars.ContextVar("last_call_usage", default=None)


def _preview(text: str, limit: int) -> str:
    value = text or ""

    if len(value) <= limit:
        return value

    return f"{value[:limit]}...<{len(value) - limit} more chars>"


@dataclass
class ProviderConfig:
    """Nhà cung cấp AI tương thích OpenAI: chỉ cần base_url, api_key và model. Mọi tác vụ dùng chung nhà cung cấp đang chọn."""

    key: str
    base_url: str
    api_key: str
    model: str
    # Model suy luận (Meta Muse...): mức suy luận gửi kèm mỗi lời gọi, rỗng = không gửi (provider thường).
    reasoning_effort: str = ""

    @property
    def openai_base_url(self) -> str:
        """base_url cho OpenAI SDK (SDK tự nối "/chat/completions"): bỏ dấu "/" cuối và đuôi "/chat/completions" hoặc
        "/responses" nếu người dùng dán nguyên endpoint (16/11/2026: dán https://api.meta.ai/v1/responses -> 404)."""
        url = self.base_url.strip().rstrip("/")

        for suffix in ("/chat/completions", "/responses"):
            url = url.removesuffix(suffix)

        return url


_active_cache: tuple[float, str] | None = None


async def active_provider_key() -> str:
    """Khoá nhà cung cấp đang chọn (ai_settings.active_provider), rỗng nếu chưa chọn; cache như cấu hình provider."""
    global _active_cache
    now = time.monotonic()

    if _active_cache is not None and now - _active_cache[0] < _PROVIDER_CACHE_TTL_SECONDS:
        return _active_cache[1]
    key = ""

    try:
        from app.services.accounts.config_db.ai_config import get_ai_settings

        key = str((await get_ai_settings()).get("active_provider") or "").strip().lower()
    except Exception as exc:  # noqa: BLE001 - không đọc được thì giữ lựa chọn cũ
        logger.warning("ai_active_provider_load_failed", error=exc)

        if _active_cache is not None:
            return _active_cache[1]
    _active_cache = (now, key)

    return key


@dataclass
class AIUsage:
    """Số token mà nhà cung cấp báo cho một lượt gọi mô hình."""

    prompt_tokens: int | None = None
    completion_tokens: int | None = None
    total_tokens: int | None = None

    def as_log_fields(self) -> dict[str, int | None]:
        """Chuyển số liệu token thành các trường kèm theo sự kiện log."""
        return {
            "prompt_tokens": self.prompt_tokens,
            "completion_tokens": self.completion_tokens,
            "total_tokens": self.total_tokens,
        }


@dataclass
class AIResponse:
    """Kết quả từ nhà cung cấp AI cùng thông tin model và mức sử dụng."""

    ok: bool
    provider: str
    task: str
    model: str
    content: str = ""
    finish_reason: str | None = None
    usage: AIUsage | None = None
    latency_ms: int = 0
    platform: str | None = None

    def as_log_fields(self) -> dict[str, Any]:
        """Gom thông tin nhà cung cấp, model và mức sử dụng để ghi log."""
        fields: dict[str, Any] = {
            "ok": self.ok,
            "provider": self.provider,
            "task": self.task,
            "model": self.model,
            "finish_reason": self.finish_reason,
            "latency_ms": self.latency_ms,
            "content_chars": len(self.content or ""),
            "content": _preview(self.content, _CONTENT_LOG_CHARS),
            "platform": self.platform,
        }

        if self.usage is not None:
            fields.update(self.usage.as_log_fields())

        return fields


_provider_cache: dict[str, tuple[float, ProviderConfig | None]] = {}
_openai_clients: dict[tuple[str, str], OpenAI] = {}
_concurrency: dict[str, asyncio.Semaphore] = {}


def invalidate_provider_cache(key: str | None = None) -> None:
    """Xoá cấu hình provider đã cache để lần gọi sau đọc lại từ D1 (và tạo lại
    OpenAI client nếu base_url/api_key đổi) - gọi ngay sau khi sửa ai_providers trên
    dashboard. key=None xoá cache của mọi provider."""
    global _active_cache
    _active_cache = None

    if key is None:
        _provider_cache.clear()
    else:
        _provider_cache.pop(key, None)


async def load_provider(key: str | None = None) -> ProviderConfig | None:
    """Đọc {key, base_url, api_key, model} từ ai_providers (D1), cache vài giây. `key=None` = nhà cung cấp đang chọn.
    Trả về None nếu chưa chọn / dòng chưa tồn tại / thiếu base_url hoặc api_key - bên gọi coi như "chưa cấu hình", cùng quy
    ước fail open như mọi chỗ khác trong app/ai."""
    key = key or await active_provider_key()

    if not key:
        return None
    now = time.monotonic()
    cached = _provider_cache.get(key)

    if cached is not None and now - cached[0] < _PROVIDER_CACHE_TTL_SECONDS:
        return cached[1]

    cfg: ProviderConfig | None = None

    try:
        from app.repositories.d1.config.d1_store import get_ai_provider

        row = await get_ai_provider(key)

        if row and row.get("base_url") and row.get("api_key"):
            cfg = ProviderConfig(
                key=key,
                base_url=row["base_url"],
                api_key=row["api_key"],
                model=(row.get("model") or "").strip(),
                reasoning_effort=(row.get("reasoning_effort") or "").strip(),
            )
    except Exception as exc:  # noqa: BLE001 - đọc cấu hình provider lỗi thì dùng bản cache/None, không làm hỏng lời gọi AI
        logger.warning("ai_provider_load_failed", provider=key, error=exc)
    _provider_cache[key] = (now, cfg)

    return cfg


def client_for(cfg: ProviderConfig) -> OpenAI:
    """Lấy client tương ứng với nhà cung cấp đã chọn."""
    cache_key = (cfg.openai_base_url, cfg.api_key)
    client = _openai_clients.get(cache_key)

    if client is None:
        client = OpenAI(
            base_url=cfg.openai_base_url,
            api_key=cfg.api_key,
            timeout=httpx.Timeout(settings.ai_request_timeout_seconds, connect=5.0),
        )
        _openai_clients[cache_key] = client

    return client


def build_chat_model(
    *,
    base_url: str,
    api_key: str,
    model: str,
    temperature: float | None = None,
    max_tokens: int | None = None,
    timeout: float = LLM_TIMEOUT_SECONDS,
) -> ChatOpenAI:
    """Dựng ChatOpenAI (LangChain) với timeout (mặc định 60 giây) và số lần thử lại thống nhất."""
    from langchain_openai import ChatOpenAI

    return ChatOpenAI(
        base_url=base_url,
        api_key=api_key,
        model=model,
        temperature=temperature,
        max_tokens=max_tokens,
        timeout=timeout,
        max_retries=LLM_MAX_RETRIES,
    )


def chat_model_for(cfg: ProviderConfig, model: str, max_tokens: int | None) -> ChatOpenAI:
    """Mô hình LangChain của cùng nhà cung cấp: cùng base_url, api_key và timeout (`ai_request_timeout_seconds`) với `client_for`."""

    return build_chat_model(
        base_url=cfg.openai_base_url,
        api_key=cfg.api_key,
        model=model,
        max_tokens=max_tokens,
        timeout=settings.ai_request_timeout_seconds,
    )


class AICallTimeout(Exception):
    """Một lần gọi AI vượt `ai_call_total_timeout_seconds`; được coi là lỗi tạm thời của nhà cung cấp."""


def _concurrency_for(key: str) -> asyncio.Semaphore:
    sem = _concurrency.get(key)

    if sem is None:
        sem = asyncio.Semaphore(max(1, settings.ai_provider_concurrency))
        _concurrency[key] = sem

    return sem


def provider_slot(key: str) -> asyncio.Semaphore:
    """Semaphore giới hạn số lời gọi đồng thời tới một nhà cung cấp, dùng chung với call_ai (vd agent LangGraph)."""
    return _concurrency_for(key)


def _invoke(
    cfg: ProviderConfig,
    *,
    model: str,
    system_prompt: str,
    user_prompt: str,
    temperature: float,
    max_tokens: int | None,
    image: bytes | None = None,
) -> Any:
    client = client_for(cfg)
    user_content: Any = user_prompt

    if image:
        # Có ảnh: nội dung user là danh sách [ảnh, chữ] theo định dạng vision của OpenAI.
        encoded = base64.b64encode(image).decode()
        user_content = [
            {"type": "image_url", "image_url": {"url": "data:image/jpeg;base64," + encoded}},
            {"type": "text", "text": user_prompt},
        ]
    params: dict[str, Any] = {
        "model": model,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_content},
        ],
        "temperature": temperature,
    }

    if max_tokens is not None:
        params["max_tokens"] = max_tokens

    if cfg.reasoning_effort:
        # Model suy luận: phần suy luận ẩn tính vào max_tokens (đo 16/11/2026 với muse-ember-1.0: max_tokens=120 -> nghĩ
        # 118 token, hết hạn mức trước khi viết chữ nào, nội dung rỗng). Cộng thêm REASONING_TOKEN_HEADROOM cho phần nghĩ.
        params["reasoning_effort"] = cfg.reasoning_effort

        if max_tokens is not None:
            params["max_tokens"] = max_tokens + REASONING_TOKEN_HEADROOM

    # Stream rồi ghép lại: gateway cắt request im lặng quá 60 giây, stream giữ kết nối có dữ liệu.
    def consume(params: dict[str, Any]) -> tuple[list[str], Any, Any]:
        content: list[str] = []
        finish_reason = None
        usage = None

        for chunk in client.chat.completions.create(**params, stream=True, stream_options={"include_usage": True}):
            if getattr(chunk, "usage", None) is not None:
                usage = chunk.usage
            if not chunk.choices:
                continue
            choice = chunk.choices[0]
            if choice.delta and choice.delta.content:
                content.append(choice.delta.content)
            finish_reason = choice.finish_reason or finish_reason

        return content, finish_reason, usage

    try:
        content, finish_reason, usage = consume(params)
    except Exception as exc:
        # Vài model từ chối temperature (lỗi tới giữa stream): gọi lại một lần không kèm temperature.
        if "temperature" not in str(exc).lower() or "temperature" not in params:
            raise
        params = {k: v for k, v in params.items() if k != "temperature"}
        content, finish_reason, usage = consume(params)
    message = SimpleNamespace(content="".join(content))

    return SimpleNamespace(choices=[SimpleNamespace(message=message, finish_reason=finish_reason)], usage=usage)


def _usage_of(completion: Any) -> AIUsage | None:
    """Số token của một completion, hoặc None khi provider không trả usage."""
    raw_usage = getattr(completion, "usage", None)

    if raw_usage is None:
        return None

    return AIUsage(
        prompt_tokens=getattr(raw_usage, "prompt_tokens", None),
        completion_tokens=getattr(raw_usage, "completion_tokens", None),
        total_tokens=getattr(raw_usage, "total_tokens", None),
    )


async def _call_once(
    cfg: ProviderConfig,
    *,
    provider: str,
    task: str,
    model: str,
    system_prompt: str,
    user_prompt: str,
    temperature: float,
    max_tokens: int | None,
    platform: str | None,
    image: bytes | None = None,
) -> str:
    """Một lần gọi model (chạy _invoke trong thread), log kết quả, ghi last_call_usage và trả về nội dung. Lỗi của provider
    được ném thẳng lên cho vòng retry của call_ai."""
    started = time.perf_counter()
    invoke_args: dict[str, Any] = {
        "model": model,
        "system_prompt": system_prompt or "",
        "user_prompt": user_prompt,
        "temperature": temperature,
        "max_tokens": max_tokens,
    }

    if image:
        # Chỉ truyền `image` khi có ảnh, để lời gọi chỉ chữ giữ nguyên như cũ.
        invoke_args["image"] = image
    # _invoke chạy đồng bộ trong thread nên không huỷ được thread; wait_for chỉ giải phóng phía async (semaphore, offset ingest),
    # thread mồ côi tự kết thúc khi socket đóng hoặc hết ai_request_timeout_seconds.
    try:
        completion = await asyncio.wait_for(
            asyncio.to_thread(_invoke, cfg, **invoke_args),
            timeout=settings.ai_call_total_timeout_seconds,
        )
    except TimeoutError as timeout_exc:
        logger.warning(
            "ai_call_timeout",
            provider=provider,
            task=task,
            model=model,
            platform=platform,
            timeout_seconds=settings.ai_call_total_timeout_seconds,
        )
        raise AICallTimeout(f"ai_call_timeout_after_{settings.ai_call_total_timeout_seconds}s") from timeout_exc
    latency_ms = int((time.perf_counter() - started) * 1000)

    choice = completion.choices[0] if completion.choices else None
    content = (choice.message.content if choice and choice.message else None) or ""
    finish_reason = getattr(choice, "finish_reason", None) if choice else None
    usage = _usage_of(completion)
    result = AIResponse(
        ok=bool(content),
        provider=provider,
        task=task,
        model=model,
        content=content,
        finish_reason=str(finish_reason) if finish_reason else None,
        usage=usage,
        latency_ms=latency_ms,
        platform=platform,
    )
    logger.info("ai_call_finished", **result.as_log_fields())

    if not content and str(finish_reason) == "length":
        # Model suy luận dùng hết max_tokens để nghĩ: tăng max_tokens của tác vụ hoặc hạ reasoning_effort.
        logger.warning(
            "ai_call_truncated_empty",
            provider=provider,
            task=task,
            model=model,
            max_tokens=max_tokens,
            reasoning_effort=cfg.reasoning_effort or None,
        )
    last_call_usage.set(usage)

    return content


async def _fail_rate_limited(
    provider: str, task: str, model: str, platform: str | None, exc: Exception, attempt: int
) -> None:
    """Hết lượt retry vì 429: ghi mốc ví AI (insufficient_quota đi kèm 429) rồi log lỗi."""
    await note_ai_wallet_error(provider, exc)
    logger.error(
        "ai_call_failed",
        provider=provider,
        task=task,
        model=model,
        platform=platform,
        error="rate_limited",
        attempts=attempt,
    )


async def _wait_before_retry(provider: str, task: str, attempt: int) -> None:
    """Log rồi ngủ (backoff tăng dần + nhiễu) trước lần retry sau lỗi 429."""
    delay = _RETRY_BASE_SECONDS * attempt + random.uniform(0, 1)
    logger.warning(
        "ai_rate_limited_retrying",
        provider=provider,
        attempt=attempt,
        delay_seconds=round(delay, 1),
        task=task,
    )
    await asyncio.sleep(delay)


def _is_transient_error(exc: Exception) -> bool:
    """Lỗi tạm thời của nhà cung cấp đáng thử lại: mất kết nối / timeout, 5xx, hoặc APIError không có mã trạng thái.
    Không bao giờ retry 4xx (400/401/403/404/422...) và lỗi ngoài openai.

    Args:
        exc: Ngoại lệ bắt được.

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """
    if isinstance(exc, openai.RateLimitError):
        return False

    if isinstance(exc, AICallTimeout):
        return True

    if isinstance(exc, openai.APIConnectionError):
        return True

    if isinstance(exc, openai.InternalServerError):
        return True

    if isinstance(exc, openai.APIStatusError):
        return False

    # APIError còn lại (không có mã trạng thái), ví dụ transform_error của stream.
    return isinstance(exc, openai.APIError)


async def _wait_before_transient_retry(provider: str, task: str, attempt: int, exc: Exception) -> None:
    """Log rồi ngủ (cùng backoff với 429) trước lần retry sau lỗi tạm thời của nhà cung cấp."""
    logger.warning(
        "ai_transient_retrying",
        provider=provider,
        task=task,
        attempt=attempt,
        error_type=type(exc).__name__,
    )
    await _wait_before_retry(provider, task, attempt)


async def _fail_call(provider: str, task: str, model: str, platform: str | None, exc: Exception) -> None:
    """Lỗi khác 429: ghi mốc ví hết tiền (402) cho cảnh báo Telegram (app.services.ops.ops_alerts) rồi log lỗi."""
    await note_ai_wallet_error(provider, exc)
    logger.error(
        "ai_call_failed",
        provider=provider,
        task=task,
        model=model,
        platform=platform,
        error=exc,
    )


async def call_ai(
    *,
    provider: str | None = None,
    task: str,
    user_prompt: str,
    system_prompt: str = "",
    model: str | None = None,
    temperature: float = 0.0,
    max_tokens: int | None = None,
    platform: str | None = None,
    image: bytes | None = None,
) -> str:
    """Một lần chat completion qua nhà cung cấp `provider` (mặc định: nhà cung cấp đang chọn). Retry khi gặp 429 có backoff (và tối đa 2 lần cho lỗi tạm thời: mất kết nối, 5xx, APIError không mã),
    mỗi nhà cung cấp một semaphore giới hạn số lời gọi đồng thời. Raise RuntimeError nếu chưa cấu hình / thiếu model, hoặc
    raise lỗi OpenAI gốc sau khi retry hết - mọi bên gọi trong app/ai đều đã bắt rộng và fail open."""
    cfg = await load_provider(provider)

    if cfg is None:
        raise RuntimeError("ai_provider_not_configured")
    provider = cfg.key
    resolved_model = (model or cfg.model or "").strip()

    if not resolved_model:
        raise RuntimeError(f"ai_provider_model_not_configured:{provider}")

    logger.info(
        "ai_call_started",
        provider=provider,
        task=task,
        model=resolved_model,
        platform=platform,
        temperature=temperature,
        max_tokens=max_tokens,
        system_prompt_chars=len(system_prompt or ""),
        user_prompt_chars=len(user_prompt or ""),
        system_prompt=_preview(system_prompt or "", _PROMPT_LOG_CHARS),
        user_prompt=_preview(user_prompt or "", _PROMPT_LOG_CHARS),
    )

    async with _concurrency_for(provider):
        rate_attempt = 0
        transient_attempt = 0

        while True:
            try:
                return await _call_once(
                    cfg,
                    provider=provider,
                    task=task,
                    model=resolved_model,
                    system_prompt=system_prompt,
                    user_prompt=user_prompt,
                    temperature=temperature,
                    max_tokens=max_tokens,
                    platform=platform,
                    image=image,
                )
            except openai.RateLimitError as exc:
                rate_attempt += 1

                if rate_attempt >= _MAX_RATE_LIMIT_RETRIES:
                    await _fail_rate_limited(provider, task, resolved_model, platform, exc, rate_attempt)
                    raise

                await _wait_before_retry(provider, task, rate_attempt)
            except Exception as exc:
                if _is_transient_error(exc) and transient_attempt < _MAX_TRANSIENT_RETRIES:
                    transient_attempt += 1
                    await _wait_before_transient_retry(provider, task, transient_attempt, exc)
                    continue

                await _fail_call(provider, task, resolved_model, platform, exc)
                raise


async def resolve_active_provider(provider: str | None = None, model: str | None = None) -> tuple[ProviderConfig, str]:
    """Đọc cấu hình nhà cung cấp đang chọn và tên model từ cinemark-config-db; raise RuntimeError nếu thiếu."""
    cfg = await load_provider(provider)

    if cfg is None:
        raise RuntimeError("ai_provider_not_configured")
    resolved_model = (model or cfg.model or "").strip()

    if not resolved_model:
        raise RuntimeError(f"ai_provider_model_not_configured:{cfg.key}")

    return cfg, resolved_model


def _build_stream_params(
    cfg: ProviderConfig,
    *,
    model: str,
    messages: list[dict[str, str]],
    temperature: float,
    max_tokens: int | None,
) -> dict[str, Any]:
    """Tạo bộ tham số gửi tới OpenAI chat.completions cho luồng hội thoại nhiều lượt."""
    params: dict[str, Any] = {
        "model": model,
        "messages": messages,
        "temperature": temperature,
    }

    if max_tokens is not None:
        params["max_tokens"] = max_tokens

    if cfg.reasoning_effort:
        params["reasoning_effort"] = cfg.reasoning_effort

        if max_tokens is not None:
            params["max_tokens"] = max_tokens + REASONING_TOKEN_HEADROOM

    return params


def _stream_in_thread(
    cfg: ProviderConfig,
    params: dict[str, Any],
    loop: asyncio.AbstractEventLoop,
    queue: asyncio.Queue[tuple[str, Any]],
) -> None:
    """Đọc stream OpenAI trong worker thread rồi đẩy từng mẩu chữ sang asyncio.Queue."""
    client = client_for(cfg)

    def push(kind: str, payload: Any) -> None:
        loop.call_soon_threadsafe(queue.put_nowait, (kind, payload))

    def drain(call_params: dict[str, Any]) -> tuple[Any, Any, int]:
        emitted = 0
        finish_reason = None
        usage = None

        for chunk in client.chat.completions.create(**call_params, stream=True, stream_options={"include_usage": True}):
            if getattr(chunk, "usage", None) is not None:
                usage = chunk.usage
            if not chunk.choices:
                continue
            choice = chunk.choices[0]
            if choice.delta and choice.delta.content:
                emitted += 1
                push("chunk", choice.delta.content)
            finish_reason = choice.finish_reason or finish_reason

        return finish_reason, usage, emitted

    try:
        try:
            finish_reason, usage, _ = drain(params)
        except Exception as exc:
            if "temperature" not in str(exc).lower() or "temperature" not in params:
                raise
            without_temp = {key: value for key, value in params.items() if key != "temperature"}
            finish_reason, usage, _ = drain(without_temp)
        push("done", (finish_reason, usage))
    except Exception as exc:  # noqa: BLE001 - đẩy ngoại lệ về vòng async để retry/log đúng chuẩn
        push("error", exc)


async def stream_ai_messages(
    cfg: ProviderConfig,
    *,
    task: str,
    model: str,
    system_prompt: str,
    user_prompt: str,
    history: list[dict[str, str]] | None = None,
    temperature: float = 0.4,
    max_tokens: int | None = 1500,
    platform: str | None = None,
) -> AsyncIterator[str]:
    """Stream từng mẩu nội dung của chat completion nhiều lượt có semaphore, retry 429 và ghi log usage."""
    provider = cfg.key
    messages: list[dict[str, str]] = [{"role": "system", "content": system_prompt or ""}]

    if history:
        messages.extend(history)
    messages.append({"role": "user", "content": user_prompt})
    params = _build_stream_params(
        cfg,
        model=model,
        messages=messages,
        temperature=temperature,
        max_tokens=max_tokens,
    )

    logger.info(
        "ai_call_started",
        provider=provider,
        task=task,
        model=model,
        platform=platform,
        temperature=temperature,
        max_tokens=max_tokens,
        system_prompt_chars=len(system_prompt or ""),
        user_prompt_chars=len(user_prompt or ""),
        system_prompt=_preview(system_prompt or "", _PROMPT_LOG_CHARS),
        user_prompt=_preview(user_prompt or "", _PROMPT_LOG_CHARS),
    )

    async with _concurrency_for(provider):
        for attempt in range(1, _MAX_RATE_LIMIT_RETRIES + 1):
            started = time.perf_counter()
            loop = asyncio.get_running_loop()
            queue: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
            worker = loop.run_in_executor(None, _stream_in_thread, cfg, params, loop, queue)
            pieces: list[str] = []
            try:
                while True:
                    kind, payload = await queue.get()
                    if kind == "chunk":
                        pieces.append(payload)
                        yield payload
                        continue
                    if kind == "error":
                        raise payload
                    finish_reason, raw_usage = payload
                    break
                await worker
                latency_ms = int((time.perf_counter() - started) * 1000)
                content = "".join(pieces)
                usage = _usage_of(SimpleNamespace(usage=raw_usage))
                result = AIResponse(
                    ok=bool(content),
                    provider=provider,
                    task=task,
                    model=model,
                    content=content,
                    finish_reason=str(finish_reason) if finish_reason else None,
                    usage=usage,
                    latency_ms=latency_ms,
                    platform=platform,
                )
                logger.info("ai_call_finished", **result.as_log_fields())
                if not content and str(finish_reason) == "length":
                    logger.warning(
                        "ai_call_truncated_empty",
                        provider=provider,
                        task=task,
                        model=model,
                        max_tokens=max_tokens,
                        reasoning_effort=cfg.reasoning_effort or None,
                    )
                last_call_usage.set(usage)
                return
            except openai.RateLimitError as exc:
                await asyncio.gather(worker, return_exceptions=True)
                if pieces or attempt == _MAX_RATE_LIMIT_RETRIES:
                    await _fail_rate_limited(provider, task, model, platform, exc, attempt)
                    raise
                await _wait_before_retry(provider, task, attempt)
            except Exception as exc:
                await asyncio.gather(worker, return_exceptions=True)
                await _fail_call(provider, task, model, platform, exc)
                raise


def parse_json_response(response: str) -> dict | list:
    """Đọc JSON từ câu trả lời của model, rộng rãi theo thứ tự: bỏ khối code Markdown nếu model lỡ bọc câu trả lời trong đó
    dù đã được dặn không làm vậy; json.loads; nếu dư dữ liệu ("Extra data": chữ hoặc object thứ hai phía sau) thì lấy giá trị
    JSON đầu tiên; nếu có chữ phía trước thì đọc từ dấu "{" đầu tiên. Chỉ nhận object hoặc mảng. Raise json.JSONDecodeError
    (lỗi của lần đọc đầu) với mọi dữ liệu còn lại sai định dạng - bên gọi nên bắt rộng và fail open.

    Args:
        response: Phản hồi nhận được từ dịch vụ.
    """
    cleaned = JSON_FENCE_RE.sub("", response.strip())

    try:
        return json.loads(cleaned)
    except json.JSONDecodeError:
        decoder = json.JSONDecoder()
        starts = [0]
        brace = cleaned.find("{")

        if brace > 0:
            starts.append(brace)

        for start in starts:
            try:
                value = decoder.raw_decode(cleaned[start:])[0]
            except json.JSONDecodeError:
                continue  # vị trí này không đọc được: thử vị trí khác, hết chỗ thì ném lỗi của lần đọc đầu
            if isinstance(value, dict | list):
                return value
        raise

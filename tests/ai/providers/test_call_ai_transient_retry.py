"""call_ai: retry lỗi tạm thời của nhà cung cấp (tối đa 2 lần thêm), không retry 4xx; 429 giữ nguyên."""

from __future__ import annotations

import httpx
import openai
import pytest

from app.ai.providers import client as ai_client

CFG = ai_client.ProviderConfig(key="bee", base_url="http://b/v1", api_key="k", model="haiku")
REQUEST = httpx.Request("POST", "http://x")


def _api_error() -> openai.APIError:
    return openai.APIError("native stream transport failed", request=REQUEST, body=None)


def _bad_request() -> openai.BadRequestError:
    return openai.BadRequestError("bad", response=httpx.Response(400, request=REQUEST), body=None)


def _rate_limit() -> openai.RateLimitError:
    return openai.RateLimitError("limited", response=httpx.Response(429, request=REQUEST), body=None)


def _setup(monkeypatch, results: list):
    calls = {"invoke": 0, "sleep": 0}

    async def fake_load(key=None):
        return CFG

    async def fake_call_once(cfg, **kwargs):
        calls["invoke"] += 1
        item = results.pop(0)

        if isinstance(item, Exception):
            raise item

        return item

    async def fake_sleep(seconds):
        calls["sleep"] += 1

    async def fake_wallet(provider, exc):
        return None

    monkeypatch.setattr(ai_client, "load_provider", fake_load)
    monkeypatch.setattr(ai_client, "_call_once", fake_call_once)
    monkeypatch.setattr(ai_client, "note_ai_wallet_error", fake_wallet)
    monkeypatch.setattr(ai_client, "_concurrency", {})
    monkeypatch.setattr(ai_client.asyncio, "sleep", fake_sleep)

    return calls


async def test_transient_then_success(monkeypatch) -> None:
    calls = _setup(monkeypatch, [_api_error(), "ok"])

    assert await ai_client.call_ai(task="t", user_prompt="hỏi") == "ok"
    assert calls["invoke"] == 2
    assert calls["sleep"] == 1


async def test_transient_three_times_raises(monkeypatch) -> None:
    calls = _setup(monkeypatch, [_api_error(), _api_error(), _api_error()])

    with pytest.raises(openai.APIError):
        await ai_client.call_ai(task="t", user_prompt="hỏi")

    assert calls["invoke"] == 3


async def test_bad_request_not_retried(monkeypatch) -> None:
    calls = _setup(monkeypatch, [_bad_request(), "ok"])

    with pytest.raises(openai.BadRequestError):
        await ai_client.call_ai(task="t", user_prompt="hỏi")

    assert calls["invoke"] == 1


async def test_rate_limit_unchanged(monkeypatch) -> None:
    calls = _setup(monkeypatch, [_rate_limit(), _rate_limit(), _rate_limit(), "ok"])

    with pytest.raises(openai.RateLimitError):
        await ai_client.call_ai(task="t", user_prompt="hỏi")

    assert calls["invoke"] == 3
    assert calls["sleep"] == 2


async def test_total_timeout_is_transient(monkeypatch) -> None:
    import time

    def slow_invoke(cfg, **kwargs):
        time.sleep(0.3)
        raise AssertionError("must not be awaited past the timeout")

    async def fake_load(key=None):
        return CFG

    async def fake_wallet(provider, exc):
        return None

    async def fake_sleep(seconds):
        return None

    monkeypatch.setattr(ai_client, "load_provider", fake_load)
    monkeypatch.setattr(ai_client, "note_ai_wallet_error", fake_wallet)
    monkeypatch.setattr(ai_client, "_concurrency", {})
    monkeypatch.setattr(ai_client, "_invoke", slow_invoke)
    monkeypatch.setattr(ai_client.settings, "ai_call_total_timeout_seconds", 0.05)
    monkeypatch.setattr(ai_client.asyncio, "sleep", fake_sleep)

    assert ai_client._is_transient_error(ai_client.AICallTimeout("x")) is True

    with pytest.raises(ai_client.AICallTimeout):
        await ai_client.call_ai(task="t", user_prompt="hỏi")

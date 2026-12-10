"""Ghim hành vi call_ai (app/ai/providers/client.py) cho đợt refactor 5.

Provider, OpenAI, giờ ngủ, đồng hồ giả: mỗi kịch bản ghi lại đối số truyền vào _invoke, lần ngủ, log, cảnh báo ví AI, giá trị
last_call_usage và kết quả / ngoại lệ, rồi so mã băm với bản chụp từ code gốc.
"""

import asyncio
import json
import os
from types import SimpleNamespace

import httpx
import openai
import pytest

from app.ai.providers import client as ai_client
from tests.support.pin_helpers import FakeLogger, digest


def _rate_limit():
    request = httpx.Request("POST", "http://x")
    return openai.RateLimitError("limited", response=httpx.Response(429, request=request), body=None)


def _completion(content, finish="stop", usage=(3, 4, 7), with_choice=True, message=True):
    choices = []
    if with_choice:
        choices = [SimpleNamespace(message=SimpleNamespace(content=content) if message else None, finish_reason=finish)]
    usage_value = (
        SimpleNamespace(prompt_tokens=usage[0], completion_tokens=usage[1], total_tokens=usage[2]) if usage else None
    )
    return SimpleNamespace(choices=choices, usage=usage_value)


def _run(*, provider_cfg, results=(), call=None, monkeypatch):
    events: list = []
    queue = list(results)
    ticks = iter(x * 0.01 for x in range(1, 1000))

    async def fake_load(key=None):
        events.append(["load_provider", key])
        return provider_cfg

    def fake_invoke(cfg, **kwargs):
        events.append(["invoke", cfg.key, kwargs])
        item = queue.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    async def fake_sleep(seconds):
        events.append(["sleep", seconds])

    async def fake_wallet(provider, exc):
        events.append(["wallet", provider, type(exc).__name__])

    monkeypatch.setattr(ai_client, "load_provider", fake_load)
    monkeypatch.setattr(ai_client, "_invoke", fake_invoke)
    monkeypatch.setattr(ai_client, "note_ai_wallet_error", fake_wallet)
    monkeypatch.setattr(ai_client, "_concurrency", {})
    monkeypatch.setattr(ai_client.asyncio, "sleep", fake_sleep)
    monkeypatch.setattr(ai_client.random, "uniform", lambda low, high: 0.5)
    monkeypatch.setattr(ai_client.time, "perf_counter", lambda: next(ticks))
    monkeypatch.setattr(ai_client, "logger", FakeLogger(events))

    arguments = {"task": "t", "user_prompt": "hỏi"}
    arguments.update(call or {})

    async def go():
        ai_client.last_call_usage.set(None)
        try:
            result = await ai_client.call_ai(**arguments)
            events.append(["result", result])
        except Exception as exc:  # noqa: BLE001 - ghi lại kiểu ngoại lệ
            events.append(["raised", f"{type(exc).__name__}: {exc}"])
        usage = ai_client.last_call_usage.get()
        events.append(["usage", None if usage is None else usage.as_log_fields()])

    asyncio.run(go())
    events.append(["left", len(queue)])
    return events


CFG = ai_client.ProviderConfig(key="bee", base_url="http://b/v1", api_key="k", model="haiku")
CFG_REASONING = ai_client.ProviderConfig(key="muse", base_url="http://m", api_key="k", model="", reasoning_effort="low")

SCENARIOS = {
    "not_configured": lambda: {"provider_cfg": None},
    "no_model": lambda: {"provider_cfg": CFG_REASONING},
    "model_override_when_cfg_has_none": lambda: {
        "provider_cfg": CFG_REASONING,
        "call": {"model": " custom "},
        "results": [_completion("xin chào")],
    },
    "success_with_usage": lambda: {
        "provider_cfg": CFG,
        "results": [_completion("trả lời")],
        "call": {
            "system_prompt": "hệ thống",
            "temperature": 0.3,
            "max_tokens": 50,
            "platform": "tiktok",
            "provider": "bee",
        },
    },
    "success_without_usage": lambda: {"provider_cfg": CFG, "results": [_completion("ok", usage=None)]},
    "partial_usage": lambda: {"provider_cfg": CFG, "results": [_completion("ok", usage=(None, 2, None))]},
    "no_system_prompt_none": lambda: {
        "provider_cfg": CFG,
        "results": [_completion("ok")],
        "call": {"system_prompt": None},
    },
    "long_prompts_previewed": lambda: {
        "provider_cfg": CFG,
        "results": [_completion("x" * 5000)],
        "call": {"system_prompt": "s" * 2500, "user_prompt": "u" * 2500},
    },
    "empty_content_finish_length": lambda: {
        "provider_cfg": CFG_REASONING,
        "results": [_completion("", finish="length")],
        "call": {"model": "m", "max_tokens": 10},
    },
    "empty_content_finish_stop": lambda: {"provider_cfg": CFG, "results": [_completion("", finish="stop")]},
    "empty_content_no_finish": lambda: {"provider_cfg": CFG, "results": [_completion("", finish=None)]},
    "content_none": lambda: {"provider_cfg": CFG, "results": [_completion(None)]},
    "no_choices": lambda: {"provider_cfg": CFG, "results": [_completion("", with_choice=False)]},
    "choice_without_message": lambda: {"provider_cfg": CFG, "results": [_completion("x", message=False)]},
    "rate_limited_then_ok": lambda: {
        "provider_cfg": CFG,
        "results": [_rate_limit(), _rate_limit(), _completion("sau retry")],
    },
    "rate_limited_exhausted": lambda: {"provider_cfg": CFG, "results": [_rate_limit(), _rate_limit(), _rate_limit()]},
    "generic_error_not_retried": lambda: {
        "provider_cfg": CFG,
        "results": [RuntimeError("402 insufficient"), _completion("x")],
    },
    "generic_error_after_rate_limit": lambda: {"provider_cfg": CFG, "results": [_rate_limit(), ValueError("bad")]},
    "uses_active_provider_when_none": lambda: {
        "provider_cfg": CFG,
        "results": [_completion("ok")],
        "call": {"provider": None},
    },
}

PINS = {
    "choice_without_message": "91f4e539105abd32",
    "content_none": "91f4e539105abd32",
    "empty_content_finish_length": "1391aa4e17e11ac9",
    "empty_content_finish_stop": "91f4e539105abd32",
    "empty_content_no_finish": "17b1107f47806c87",
    "generic_error_after_rate_limit": "152a0d191e887f70",
    "generic_error_not_retried": "5b451c7ed3366e23",
    "long_prompts_previewed": "0b48b4b0be082a91",
    "model_override_when_cfg_has_none": "926f420d0cc33795",
    "no_choices": "17b1107f47806c87",
    "no_model": "3fb49ba24b3c6adf",
    "no_system_prompt_none": "537074dab224da39",
    "not_configured": "17091e5be213d73a",
    "partial_usage": "33a8e2dc0e5d1c37",
    "rate_limited_exhausted": "cfdf30e93e5fe09b",
    "rate_limited_then_ok": "51bf6746b635453f",
    "success_with_usage": "dc81d2458989339d",
    "success_without_usage": "d583d2c51643b26b",
    "uses_active_provider_when_none": "537074dab224da39",
}


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_call_ai_pin(name, monkeypatch):
    """Vết của kịch bản phải giống hệt bản chụp từ code gốc."""
    trace = _run(**SCENARIOS[name](), monkeypatch=monkeypatch)
    actual = digest(trace)
    if os.environ.get("PIN_DUMP"):
        print("==", name, actual)
        for event in trace:
            print("  ", json.dumps(event, ensure_ascii=False, default=repr)[:300])
    assert actual == PINS.get(name), f"PIN {name} {actual}\n{trace}"

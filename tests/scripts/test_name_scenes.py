"""name_scenes.ask đi qua runtime call_llm (task scene_names), không gọi thẳng client_for; công tắc 1 tắt thì dừng."""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from scripts.clusters import name_scenes


def test_name_scenes_no_longer_uses_client_for() -> None:
    assert not hasattr(name_scenes, "client_for")
    assert not hasattr(name_scenes, "load_provider")


async def test_ask_uses_call_llm_with_image(monkeypatch) -> None:
    call = AsyncMock(return_value='{"ten": "Cảnh A", "mo_ta": "x", "chac_chan": "cao"}')
    monkeypatch.setattr(name_scenes, "call_llm", call)

    result = await name_scenes.ask("văn bản", b"img")

    assert result["ten"] == "Cảnh A"
    kwargs = call.await_args.kwargs
    assert kwargs["task"] == "scene_names"
    assert kwargs["system_prompt"] == name_scenes.SYSTEM_PROMPT
    assert kwargs["max_tokens"] == 1500
    assert kwargs["image"] == b"img"
    assert "force" not in kwargs


async def test_ask_retries_text_only_when_image_fails(monkeypatch) -> None:
    call = AsyncMock(side_effect=[RuntimeError("bad image"), '{"ten": "B"}'])
    monkeypatch.setattr(name_scenes, "call_llm", call)

    result = await name_scenes.ask("văn bản", b"img")

    assert result == {"ten": "B"}
    assert call.await_args.kwargs["image"] is None


async def test_ask_does_not_retry_when_ai_switched_off(monkeypatch) -> None:
    call = AsyncMock(side_effect=RuntimeError("ai_temporarily_disabled"))
    monkeypatch.setattr(name_scenes, "call_llm", call)

    with pytest.raises(RuntimeError, match="ai_temporarily_disabled"):
        await name_scenes.ask("văn bản", b"img")

    assert call.await_count == 1

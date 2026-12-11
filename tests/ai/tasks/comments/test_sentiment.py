"""Kiểm tra bộ phân loại AI theo lô của app/ai/tasks/comments/sentiment.py và hợp đồng
fail-open của nó: classify_sentiments không bao giờ được raise - AI sập, câu trả lời
sai định dạng hoặc thiếu, hay comment quá ngắn đều chỉ trả về None cho các comment bị
ảnh hưởng."""

from __future__ import annotations

import json
import re
from unittest.mock import AsyncMock, patch

import pytest

from app.ai.tasks.comments import sentiment
from app.ai.tasks.comments.sentiment import classify_comments


async def classify_sentiments(messages):
    """Chỉ nhãn cảm xúc của classify_comments() - hàm cùng tên trong app/ đã xoá vì chỉ test dùng."""
    return [label["sentiment"] if label else None for label in await classify_comments(messages)]


@pytest.fixture(autouse=True)
def _no_redis_cache(monkeypatch):
    """Cache nhãn theo nội dung nằm trên Redis thật - test không được đọc/ghi vào đó (và không được thấy
    nhãn mà test trước ghi)."""

    async def empty(messages):
        return [None] * len(messages)

    async def skip(pairs):
        return None

    monkeypatch.setattr(sentiment, "cached_comment_labels", empty)
    monkeypatch.setattr(sentiment, "remember_comment_labels", skip)


LONG = "Phim này hay quá, xem xong muốn coi lại lần nữa"


def _reply(*labels: str) -> str:
    return json.dumps({"results": [{"i": i, "sentiment": s} for i, s in enumerate(labels, 1)]})


def _ai(reply: str | Exception):
    call = AsyncMock(side_effect=reply) if isinstance(reply, Exception) else AsyncMock(return_value=reply)
    return (
        patch("app.ai.tasks.comments.sentiment.call_llm", call),
        patch("app.ai.tasks.comments.sentiment.ai_is_enabled", AsyncMock(return_value=True)),
    )


async def test_batch_maps_results_by_number_and_skips_short() -> None:
    call, configured = _ai(_reply("negative", "positive"))
    with call as mock_call, configured:
        result = await classify_sentiments(["Kịch bản dở quá, phí tiền vé", "ok", None, LONG])
    assert result == ["negative", None, None, "positive"]
    prompt = mock_call.await_args.kwargs["user_prompt"]
    assert (
        "1. Kịch bản dở quá" in prompt
        and "2. Phim này hay" in prompt
        and "ok" not in prompt.split("BÌNH LUẬN (")[1].split("THÔNG TIN PHIM (")[0]
    )


async def test_splits_into_batches_of_batch_size() -> None:
    calls: list[str] = []

    async def fake_call_ai(**kwargs):
        calls.append(kwargs["user_prompt"])
        count = len(re.findall(r"^\d+\. ", kwargs["user_prompt"], flags=re.MULTILINE))
        return _reply(*["neutral"] * count)

    with (
        patch.object(sentiment, "BATCH_SIZE", 3),
        patch("app.ai.tasks.comments.sentiment.call_llm", fake_call_ai),
        patch("app.ai.tasks.comments.sentiment.ai_is_enabled", AsyncMock(return_value=True)),
    ):
        result = await classify_sentiments([f"{LONG} {n}" for n in range(7)])
    assert len(calls) == 3  # 3 + 3 + 1
    assert result == ["neutral"] * 7


async def test_partial_reply_leaves_missing_as_none() -> None:
    call, configured = _ai(json.dumps({"results": [{"i": 2, "sentiment": "positive"}, {"i": 9, "sentiment": "x"}]}))
    with call, configured:
        assert await classify_sentiments([LONG, LONG]) == [None, "positive"]


async def test_ai_switched_off_returns_none_without_calling() -> None:
    with (
        patch("app.ai.tasks.comments.sentiment.call_llm", AsyncMock()) as mock_call,
        patch("app.ai.tasks.comments.sentiment.ai_is_enabled", AsyncMock(return_value=False)),
    ):
        assert await classify_sentiments([LONG]) == [None]
    mock_call.assert_not_awaited()


async def test_bad_shape_fails_open() -> None:
    call, configured = _ai('{"sentiment": "positive"}')
    with call, configured:
        assert await classify_sentiments([LONG, LONG]) == [None, None]


async def test_exception_fails_open() -> None:
    call, configured = _ai(RuntimeError("down"))
    with call, configured:
        assert (await classify_sentiments([LONG]))[0] is None


async def test_single_wrapper() -> None:
    call, configured = _ai(_reply("positive"))
    with call, configured:
        assert (await classify_sentiments([LONG]))[0] == "positive"
    assert (await classify_sentiments(["ok"]))[0] is None


async def test_unnumbered_results_map_by_order_when_counts_match() -> None:
    # Đã thấy thực tế: một system prompt cũ cho một comment làm AI bỏ mất "i".
    call, configured = _ai(json.dumps({"results": [{"sentiment": "positive"}, {"sentiment": "negative"}]}))
    with call, configured:
        assert await classify_sentiments([LONG, LONG]) == ["positive", "negative"]


async def test_aspects_and_stage_are_parsed_and_unknown_keys_dropped() -> None:
    reply = json.dumps(
        {
            "results": [
                {
                    "i": 1,
                    "sentiment": "negative",
                    "aspects": ["kich_ban:-", "dien_xuat:+", "made_up:+", "kich_ban:-"],
                    "stage": "da_xem",
                },
                {"i": 2, "sentiment": "positive", "aspects": [{"a": "quang_ba", "p": "+"}], "stage": "hong"},
                {"i": 3, "sentiment": "neutral"},
            ]
        }
    )
    call, configured = _ai(reply)
    with call as mock_call, configured:
        result = await classify_comments([LONG, LONG, LONG, "@Nguyễn Văn An"])
    assert result == [
        {"sentiment": "negative", "aspects": ["kich_ban:-", "dien_xuat:+"], "stage": "da_xem"},
        {"sentiment": "positive", "aspects": ["quang_ba:+"], "stage": "hong"},
        {"sentiment": "neutral", "aspects": [], "stage": "khac"},  # thiếu aspects/stage -> rỗng/khác, vẫn giữ sentiment
        {
            "sentiment": "neutral",
            "aspects": [],
            "stage": "hong",
            "source": "rule",
        },  # chỉ tag bạn bè: luật, không gọi AI
    ]
    prompt = mock_call.await_args.kwargs["user_prompt"]
    assert '"dien_xuat"' in prompt and '"da_xem"' in prompt  # danh sách khía cạnh/giai đoạn nằm trong user prompt


async def test_film_context_is_tagged_per_comment_and_described_once() -> None:
    film = {
        "title": "Mẹ Mìn",
        "director": "Jack Carry On",
        "cast": '["Minh Hằng", "Đại Nghĩa"]',
        "released_at": "2026-10-23",
    }
    call, configured = _ai(_reply("positive", "positive", "neutral"))
    with call as mock_call, configured:
        await classify_comments([LONG, f"{LONG} 2", f"{LONG} 3"], [film, film, None])
    prompt = mock_call.await_args.kwargs["user_prompt"]
    assert "1. [F1] Phim này hay" in prompt and "2. [F1] " in prompt and "3. Phim này hay" in prompt
    assert prompt.count("PHIM MỤC TIÊU: Mẹ Mìn") == 1
    assert "Diễn viên: Minh Hằng, Đại Nghĩa" in prompt and "Ngày khởi chiếu: 2026-10-23" in prompt

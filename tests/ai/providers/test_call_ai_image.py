"""_invoke: có ảnh thì nội dung user là danh sách [ảnh, chữ]; không ảnh thì giữ nguyên chuỗi."""

from __future__ import annotations

import base64
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from app.ai.providers.client import _invoke


def _client() -> MagicMock:
    chunk = SimpleNamespace(
        usage=None, choices=[SimpleNamespace(delta=SimpleNamespace(content="ok"), finish_reason="stop")]
    )
    client = MagicMock()
    client.chat.completions.create.side_effect = lambda **kwargs: iter([chunk])
    return client


def _user_content(image: bytes | None):
    client = _client()
    with patch("app.ai.providers.client.client_for", return_value=client):
        _invoke(
            MagicMock(reasoning_effort=""),
            model="m",
            system_prompt="s",
            user_prompt="hỏi",
            temperature=0.0,
            max_tokens=5,
            image=image,
        )

    return client.chat.completions.create.call_args.kwargs["messages"][1]["content"]


def test_without_image_content_is_plain_text() -> None:
    assert _user_content(None) == "hỏi"


def test_with_image_content_is_list() -> None:
    content = _user_content(b"abc")

    assert content == [
        {"type": "image_url", "image_url": {"url": "data:image/jpeg;base64," + base64.b64encode(b"abc").decode()}},
        {"type": "text", "text": "hỏi"},
    ]

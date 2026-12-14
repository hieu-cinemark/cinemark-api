"""Kiểm tra endpoint POST /assistant/chat (JSON, SSE stream, X-API-Key, lọc <think> và các nhánh lỗi AI)."""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.ai import runtime as ai_runtime
from app.ai.providers import client as ai_client
from app.api.routes.ai import assistant
from app.api.routes.ai.assistant import router as assistant_router
from app.core.auth import ApiKeyMiddleware
from app.core.errors import register_exception_handlers


def _make_client(api_key: str = "secret-key") -> TestClient:
    """Dựng ứng dụng FastAPI tối thiểu có ApiKeyMiddleware và bộ xử lý lỗi chuẩn."""
    app = FastAPI()
    app.add_middleware(ApiKeyMiddleware, api_key=api_key)
    register_exception_handlers(app)
    app.include_router(assistant_router)
    return TestClient(app, raise_server_exceptions=False)


def _parse_sse_events(raw_text: str) -> list[tuple[str, dict]]:
    """Tách chuỗi phản hồi text/event-stream thành danh sách (event, data_json)."""
    events: list[tuple[str, dict]] = []
    for block in raw_text.split("\n\n"):
        block = block.strip()
        if not block:
            continue
        event_name = "message"
        data_lines: list[str] = []
        for line in block.splitlines():
            if line.startswith("event:"):
                event_name = line[6:].strip()
            elif line.startswith("data:"):
                data_lines.append(line[5:].strip())
        if data_lines:
            events.append((event_name, json.loads("".join(data_lines))))
    return events


def _fake_chunk(
    content: str | None = None, finish_reason: str | None = None, usage: tuple[int, int, int] | None = None
):
    """Tạo một chunk giả giống đối tượng stream của OpenAI SDK."""
    choices = []
    if content is not None or finish_reason is not None:
        choices = [
            SimpleNamespace(
                delta=SimpleNamespace(content=content),
                finish_reason=finish_reason,
            )
        ]
    usage_obj = None
    if usage is not None:
        usage_obj = SimpleNamespace(prompt_tokens=usage[0], completion_tokens=usage[1], total_tokens=usage[2])
    return SimpleNamespace(choices=choices, usage=usage_obj)


def _stub_runtime_and_provider(monkeypatch, chunks_or_error, *, provider_cfg="default", ai_enabled=True):
    """Giả lập cấu hình AI runtime + provider và client OpenAI để test toàn bộ đường gọi thật.
    `ai_enabled` là công tắc 2 "AI chatbot" (Admin › AI): trợ lý chat tôn trọng nó, tắt thì không gọi provider."""
    recorded_calls: list[dict] = []

    async def fake_load_runtime():
        return {"enabled": ai_enabled, "prompts": {}, "updated_at": None}

    if provider_cfg == "default":
        cfg = ai_client.ProviderConfig(
            key="bee", base_url="https://ai.example.test/v1", api_key="sk-test", model="bee-chat-1"
        )
    else:
        cfg = provider_cfg

    async def fake_load_provider(key=None):
        return cfg

    def fake_client_for(_cfg):
        def create(**kwargs):
            recorded_calls.append(kwargs)
            if isinstance(chunks_or_error, Exception):
                raise chunks_or_error

            def gen():
                for item in chunks_or_error:
                    if isinstance(item, Exception):
                        raise item
                    yield item

            return gen()

        return SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(create=create)))

    async def fake_chat_enabled():
        return ai_enabled

    monkeypatch.setattr(ai_runtime, "load_ai_runtime", fake_load_runtime)
    monkeypatch.setattr(ai_runtime, "chat_ai_is_enabled", fake_chat_enabled)
    monkeypatch.setattr(ai_client, "load_provider", fake_load_provider)
    monkeypatch.setattr(ai_client, "client_for", fake_client_for)
    monkeypatch.setattr(ai_client, "_concurrency", {})
    return recorded_calls


def test_assistant_chat_requires_api_key():
    client = _make_client("secret-key")
    res = client.post("/assistant/chat", json={"question": "Xin chào"})
    assert res.status_code == 401
    body = res.json()
    assert body["error_code"] == "unauthorized"
    assert "Thiếu hoặc sai khoá API" in body["message_vi"]


def test_dashboard_agent_requires_auth_and_accepts_question_without_type(monkeypatch):
    """Chỉ nhận yêu cầu Worker xác thực và có công cụ dữ liệu đã biết."""
    run = AsyncMock(return_value={"answer": "Phân tích", "model": "agent-model"})
    monkeypatch.setattr(assistant, "run_agentic", run)
    client = _make_client()
    request = {
        "question": "Vì sao chỉ số tăng?",
        "instructions": "Đọc biểu đồ đang mở.",
        "evidence": {"chart_metrics": {"peak": 42}},
    }
    auth = {"X-API-Key": "secret-key"}
    assert client.post("/assistant/agent", json=request).status_code == 401
    assert client.post("/assistant/agent", headers=auth, json={**request, "type": "agentic"}).status_code == 422
    assert (
        client.post("/assistant/agent", headers=auth, json={**request, "evidence": {"movie_list": []}}).status_code
        == 422
    )
    result = client.post("/assistant/agent", headers=auth, json=request)
    assert result.status_code == 200
    assert result.json() == {"answer": "Phân tích", "model": "agent-model"}
    run.assert_awaited_once()


def test_assistant_chat_rejects_blank_question():
    client = _make_client("secret-key")
    res = client.post(
        "/assistant/chat",
        headers={"X-API-Key": "secret-key"},
        json={"question": "   "},
    )
    assert res.status_code == 400
    body = res.json()
    assert body["error_code"] == "assistant_question_required"
    assert body["message_vi"] == "Cần nhập câu hỏi cho trợ lý."


def test_assistant_chat_json_strips_think_and_passes_history(monkeypatch):
    calls = _stub_runtime_and_provider(
        monkeypatch,
        [
            _fake_chunk("<think>Đang suy nghĩ"),
            _fake_chunk(" nội bộ</think>Chào bạn, "),
            _fake_chunk("mở **Social Dashboard** để xem sức nóng.", finish_reason="stop"),
            _fake_chunk(usage=(20, 12, 32)),
        ],
    )
    client = _make_client("secret-key")
    res = client.post(
        "/assistant/chat",
        headers={"X-API-Key": "secret-key"},
        json={
            "question": "Xem sức nóng ở đâu?",
            "history": [{"question": "Xin chào", "answer": "Chào bạn!"}],
            "stream": False,
        },
    )
    assert res.status_code == 200
    assert res.json() == {
        "answer": "Chào bạn, mở **Social Dashboard** để xem sức nóng.",
        "model": "bee-chat-1",
    }
    assert len(calls) == 1
    sent_messages = calls[0]["messages"]
    assert [m["role"] for m in sent_messages] == ["system", "user", "assistant", "user"]
    assert sent_messages[1]["content"] == "Xin chào"
    assert sent_messages[2]["content"] == "Chào bạn!"
    assert sent_messages[3]["content"] == "Xem sức nóng ở đâu?\n\nTrả lời bằng tiếng Việt."


def test_assistant_chat_sse_stream_emits_deltas_and_done(monkeypatch):
    _stub_runtime_and_provider(
        monkeypatch,
        [
            _fake_chunk("<Th"),
            _fake_chunk("InK>nghĩ...</think>"),
            _fake_chunk("Phần một "),
            _fake_chunk("và phần hai.", finish_reason="stop"),
        ],
    )
    client = _make_client("secret-key")
    res = client.post(
        "/assistant/chat",
        headers={"X-API-Key": "secret-key"},
        json={"question": "Hướng dẫn nhanh", "stream": True},
    )
    assert res.status_code == 200
    assert res.headers["content-type"].startswith("text/event-stream")
    events = _parse_sse_events(res.text)
    assert [name for name, _payload in events] == ["delta", "delta", "done"]
    deltas = [payload["t"] for name, payload in events if name == "delta"]
    assert "".join(deltas) == "Phần một và phần hai."
    done_events = [payload for name, payload in events if name == "done"]
    assert done_events == [{"answer": "Phần một và phần hai.", "model": "bee-chat-1"}]


def test_assistant_chat_errors_when_ai_not_configured(monkeypatch):
    _stub_runtime_and_provider(monkeypatch, [], provider_cfg=None)
    client = _make_client("secret-key")

    for stream_flag in (False, True):
        res = client.post(
            "/assistant/chat",
            headers={"X-API-Key": "secret-key"},
            json={"question": "Hỏi thử", "stream": stream_flag},
        )
        assert res.status_code == 502
        body = res.json()
        assert body["error_code"] == "ai_not_configured"
        assert "Chưa cấu hình" in body["message_vi"]


def test_assistant_chat_stops_without_calling_ai_when_ai_is_switched_off(monkeypatch):
    """Công tắc 2 (AI chatbot) tắt: trả lỗi tạm dừng song ngữ, không gửi request nào tới provider."""
    calls = _stub_runtime_and_provider(monkeypatch, ["không được gọi"], ai_enabled=False)
    client = _make_client("secret-key")

    for stream_flag in (False, True):
        res = client.post(
            "/assistant/chat",
            headers={"X-API-Key": "secret-key"},
            json={"question": "Hỏi thử", "stream": stream_flag},
        )
        assert res.status_code == 502
        assert res.json()["error_code"] == "ai_temporarily_unavailable"
    assert calls == []


def test_assistant_chat_json_and_stream_handle_upstream_failure(monkeypatch):
    async def fake_wallet(_provider, _exc):
        return None

    monkeypatch.setattr(ai_client, "note_ai_wallet_error", fake_wallet)

    # 1. Chế độ JSON: provider ném lỗi -> HTTP 502 kèm mã lỗi song ngữ ai_temporarily_unavailable
    _stub_runtime_and_provider(monkeypatch, RuntimeError("upstream gateway timeout"))
    client = _make_client("secret-key")
    json_res = client.post(
        "/assistant/chat",
        headers={"X-API-Key": "secret-key"},
        json={"question": "Hỏi JSON lỗi", "stream": False},
    )
    assert json_res.status_code == 502
    json_body = json_res.json()
    assert json_body["error_code"] == "ai_temporarily_unavailable"
    assert "AI tạm không dùng được" in json_body["message_vi"]

    # 2. Chế độ SSE: lỗi giữa luồng sau khi đã gửi delta -> phát khung event: error có mã song ngữ
    _stub_runtime_and_provider(
        monkeypatch,
        [
            _fake_chunk("Đang trả lời dở..."),
            RuntimeError("connection reset mid-stream"),
        ],
    )
    sse_res = client.post(
        "/assistant/chat",
        headers={"X-API-Key": "secret-key"},
        json={"question": "Hỏi SSE lỗi", "stream": True},
    )
    assert sse_res.status_code == 200
    events = _parse_sse_events(sse_res.text)
    assert events[0] == ("delta", {"t": "Đang trả lời dở..."})
    assert events[-1][0] == "error"
    assert events[-1][1]["error_code"] == "ai_temporarily_unavailable"
    assert "AI tạm không dùng được" in events[-1][1]["message_vi"]


def test_assistant_chat_lang_en_adds_english_instruction_and_rejects_unknown(monkeypatch):
    sent: list = []

    async def fake_stream(**kwargs):
        sent.append(kwargs["user_prompt"])

        async def chunks():
            yield "Hello"

        return "model-x", chunks()

    monkeypatch.setattr("app.ai.tasks.assistant_chat.stream_llm_chat", fake_stream)
    client = _make_client()
    headers = {"X-API-Key": "secret-key"}

    ok = client.post("/assistant/chat", headers=headers, json={"question": "Hi", "lang": "en"})
    assert ok.status_code == 200
    assert sent[-1] == "Hi\n\nTrả lời bằng tiếng Anh (English)."

    default = client.post("/assistant/chat", headers=headers, json={"question": "Hi"})
    assert default.status_code == 200
    assert sent[-1] == "Hi\n\nTrả lời bằng tiếng Việt."

    bad = client.post("/assistant/chat", headers=headers, json={"question": "Hi", "lang": "fr"})
    assert bad.status_code == 422
    assert bad.json()["message"]

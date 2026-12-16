"""Nhà cung cấp AI, prompt và model (schema API cài đặt)."""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field


# Nội dung prompt và thông tin nhận diện cho phần cài đặt AI.
class AiPromptOut(BaseModel):
    task: str
    system_prompt: str
    default_system_prompt: str
    # True khi prompt đang dùng là bản tuỳ chỉnh đã lưu (khác default hiện tại); client cũ bỏ qua field này.
    is_custom: bool = False


# Cấu hình AI đang áp dụng mà API trả cho trang cài đặt.
class AiSettingsOut(BaseModel):
    # Công tắc 1: AI gán nhãn & nhóm.
    enabled: bool
    # Công tắc 2: AI chatbot (trợ lý chat, agentic). Chưa đặt riêng thì bằng `enabled`.
    chat_enabled: bool = True
    # Model của nhà cung cấp đang chọn (rỗng nếu chưa chọn nhà cung cấp).
    model: str
    # Nhà cung cấp đang chọn đã có đủ base_url, api_key và model chưa.
    configured: bool
    prompts: list[AiPromptOut]
    # Nhà cung cấp đang chọn - dùng cho MỌI lời gọi AI, rỗng nếu chưa chọn.
    active_provider: str = ""
    updated_at: datetime | None = None


class AiActiveProviderUpdate(BaseModel):
    provider: str = Field(min_length=1, max_length=40, pattern="^[a-z0-9_-]+$")


class AiSettingsUpdate(BaseModel):
    enabled: bool
    # Không gửi thì giữ nguyên công tắc AI chatbot.
    chat_enabled: bool | None = None
    prompts: dict[str, str] = Field(default_factory=dict)


# Thông tin nhà cung cấp AI trả về cho trang cài đặt.
class AiProviderOut(BaseModel):
    key: str
    base_url: str
    # Có lưu secret hay chưa - không bao giờ trả về api_key thô.
    api_key_set: bool
    model: str
    reasoning_effort: str = ""
    # Đây có phải nhà cung cấp đang chọn không.
    active: bool = False
    updated_at: datetime | None = None


# Các trường có thể chỉnh của nhà cung cấp AI.
class AiProviderUpdate(BaseModel):
    base_url: str = Field(min_length=1, max_length=500)
    # None/rỗng thì giữ nguyên secret đã lưu, để đổi base_url/model mà không phải gửi lại key mỗi lần.
    api_key: str | None = Field(default=None, max_length=500)
    model: str = Field(default="", max_length=120)
    # Mức suy luận cho model suy luận (vd Meta Muse: minimal, low, medium, high). Rỗng = không gửi; None = giữ giá trị cũ.
    reasoning_effort: str | None = Field(default=None, max_length=20, pattern="^[a-z]*$")


class AiModelsRequest(BaseModel):
    """Lấy danh sách model của một nhà cung cấp để chọn: api_key trống thì dùng key đã lưu của `key`."""

    base_url: str = Field(min_length=1, max_length=500)
    api_key: str | None = Field(default=None, max_length=500)
    key: str | None = Field(default=None, max_length=40, pattern="^[a-z0-9_-]+$")


class AiModelsOut(BaseModel):
    models: list[str]

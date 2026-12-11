# app/api

Tầng HTTP. Route nằm trong `routes/`, được đăng ký trong `app/main.py`. Mọi route (trừ health) yêu cầu header
`X-API-Key` (xem `app/core/auth.py`).

Ngôn ngữ: body lỗi có trường `message` theo header `Accept-Language` (`en...` thì tiếng Anh, còn lại tiếng Việt), kèm các trường cũ
`error`, `message_vi`, `code`, `error_code`. Các endpoint AI tương tác (`POST /assistant/chat`, `POST /assistant/agent`,
`POST /rag/ask-comments`) nhận thêm `lang: "vi" | "en"` (mặc định `"vi"`) trong body để chọn ngôn ngữ câu trả lời; chi tiết ở
docs/assistant-chat.md và docs/logging.md.

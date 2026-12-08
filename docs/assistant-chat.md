# Hợp đồng API: Trợ lý chat (`POST /assistant/chat`)

Worker `cinemark` chuyển tiếp câu hỏi ở chế độ **Hỏi chung** (`POST /api/assistant/chat`) sang `cinemark-api` tại `POST /assistant/chat`.
Worker vẫn chịu trách nhiệm xác thực phiên người dùng, giới hạn tốc độ (`enforceLimit`), đọc chữ từ ảnh đính kèm (`withImageText`), làm sạch lịch sử hội thoại (`cleanTurns`) và ghi nhật ký thao tác (`ai_ask_general`). `cinemark-api` đọc cấu hình nhà cung cấp AI đang chọn từ `cinemark-config-db` và gọi LLM.

## 1. Xác thực

- Header bắt buộc (khi bật `API_AUTH_KEY` trên `cinemark-api`): `X-API-Key: <CINEMARK_API_AUTH_KEY>`.
- Thiếu hoặc sai khóa trả `401`:

```json
{
  "error": "Missing or invalid API key.",
  "code": "unauthorized",
  "error_code": "unauthorized",
  "message_vi": "Thiếu hoặc sai khoá API."
}
```

## 2. Request

- Method & Path: `POST /assistant/chat`
- Header: `Content-Type: application/json`

```json
{
  "question": "Cách đọc chỉ số sức nóng trên Social Dashboard?",
  "history": [
    {
      "question": "Xin chào",
      "answer": "Chào bạn, tôi có thể hỗ trợ gì về hệ thống Cinemark?"
    }
  ],
  "stream": false
}
```

| Trường | Kiểu | Bắt buộc | Mô tả |
|---|---|---|---|
| `question` | `string` | Có | Câu hỏi đã ghép phần chữ đọc từ ảnh (nếu có), tối đa 12.000 ký tự, không được rỗng sau khi trim |
| `history` | `array` | Không | Tối đa 12 lượt hỏi đáp trước (`{ question, answer }`), mặc định `[]` |
| `stream` | `boolean` | Không | `false` (mặc định) trả JSON một lần; `true` trả luồng SSE `text/event-stream` |

## 3. Response

### 3.1. Chế độ JSON (`stream = false`)

`HTTP 200 OK` (`application/json`):

```json
{
  "answer": "Trên **Social Dashboard**, bạn xem điểm sức nóng...",
  "model": "claude-haiku-4-5"
}
```

### 3.2. Chế độ SSE stream (`stream = true`)

`HTTP 200 OK` (`text/event-stream`):

Các khung sự kiện lần lượt được gửi cách nhau bởi dòng trống (`\n\n`):

- `delta`: phần chữ mới nối tiếp vào câu trả lời đang hiển thị (đã lọc bỏ khối `<think>...</think>`).
  ```text
  event: delta
  data: {"t": "Trên **Social Dashboard**, "}
  ```
- `replace`: thay toàn bộ chữ đang hiển thị (khi bộ lọc bỏ khối suy luận làm thay đổi phần đầu).
  ```text
  event: replace
  data: {"t": "Nội dung thay thế"}
  ```
- `done`: kết thúc thành công với toàn bộ câu trả lời cuối và tên model đã dùng.
  ```text
  event: done
  data: {"answer": "Trên **Social Dashboard**, bạn xem điểm sức nóng...", "model": "claude-haiku-4-5"}
  ```
- `error`: lỗi phát sinh giữa chừng sau khi đã mở stream HTTP 200.
  ```text
  event: error
  data: {"error": "AI is temporarily unavailable, please try again later", "code": "upstream_error", "error_code": "ai_temporarily_unavailable", "message_vi": "AI tạm không dùng được, hãy thử lại sau."}
  ```

## 4. Mã lỗi HTTP (trước khi mở stream hoặc ở chế độ JSON)

| HTTP | `code` | `error_code` | Ý nghĩa |
|---|---|---|---|
| `400` | `validation_error` | `assistant_question_required` | `question` rỗng hoặc chỉ chứa khoảng trắng |
| `401` | `unauthorized` | `unauthorized` | Thiếu hoặc sai `X-API-Key` |
| `422` | `request_invalid` | `request_invalid` | Sai kiểu dữ liệu / vượt giới hạn độ dài Pydantic |
| `502` | `upstream_error` | `ai_not_configured` | Chưa cấu hình nhà cung cấp hoặc model AI trong `cinemark-config-db` |
| `502` | `upstream_error` | `ai_temporarily_unavailable` | Nhà cung cấp LLM lỗi, timeout hoặc bị từ chối kết nối |

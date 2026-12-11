# app/ai/prompts

System prompt và khung user prompt của từng task. Chỉ chứa chuỗi và hằng số, không gọi mạng.

| Thư mục / file | Nội dung |
|---|---|
| `defaults.py` | Prompt mặc định theo key task; người vận hành có thể ghi đè trong `ai_settings.prompts` (key không đổi) |
| `assistant_chat.py`, `report.py` | Trợ lý chat hỏi chung; report Social Topic |
| `posts/` | Prompt cho bài viết: `post_relevance.py`, `relevance.py`, `review_angles.py` |
| `comments/` | Prompt cho bình luận: `sentiment.py`, `ask_comments.py` |
| `authors/` | Prompt của job AI chạy nền cho tác giả/kênh: `author_tiers.py`, `channel_niches.py` |

Phần định dạng đầu ra bắt buộc được lặp lại trong user prompt, để bản ghi đè system prompt không làm hỏng bộ parse.

# app/ai/tasks

Logic từng tác vụ AI: dựng đầu vào, gọi LLM / model, kiểm tra và chuẩn hoá câu trả lời.

| File / thư mục | Tác vụ |
|---|---|
| `posts/post_relevance.py` | Độ liên quan của bài với phim (lúc ingest) |
| `posts/review_angles.py` | Kiểm tra câu trả lời gom góc Review Angles |
| `comments/sentiment.py`, `comments/sentiment_rules.py` | Cảm xúc, khía cạnh, giai đoạn khán giả của bình luận |
| `comments/ask_comments.py` | Hỏi đáp trên bình luận một phim (RAG: truy hồi bằng `retrieval/` + `app/ml/embedding.py`, rồi gọi LLM) |
| `report.py` | Sinh report Social Topic |
| `assistant_chat.py` | Trợ lý chat hỏi chung |
| `import_parser.py` | Đọc dữ liệu tài khoản / proxy dán thô |

Mọi tác vụ fail open: lỗi AI thì trả None hoặc giữ nhãn theo luật, không làm hỏng luồng chính.

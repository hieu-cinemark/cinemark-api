# app/ml

Model học máy chạy tại chỗ, không tốn lời gọi API. Cần `requirements-ml.txt` (torch, transformers, scikit-learn) và thư mục model.
Thiếu thư viện hoặc model thì các hàm báo không khả dụng và bên gọi chuyển sang AI trả phí.

| File | Vai trò |
|---|---|
| `visobert.py` | Cảm xúc bình luận (khen / chê / trung lập); **đọc file này trước** |
| `visobert_relevance.py` | Độ liên quan của bài (related / not_related) |
| `embedding.py` | Embedding câu e5-small 384 chiều, dùng cho gom cụm và RAG |
| `clustering.py` | K-means trên vector bình luận cho bước gom cụm Social Topic |
| `comment_text.py` | Làm sạch bình luận trước khi embed (bỏ link, tag, emoji, từ cười) |
| `author_tier.py` | Đặc trưng và mô hình phân loại tầng tác giả (owned / pro / media / outsider) |

Luồng: script trong `scripts/ml/` train model, `scripts/jobs/*_label.py` nạp model ở đây để gắn nhãn hằng ngày;
`app/ai/tasks/` gọi `visobert` / `visobert_relevance` trước khi hỏi LLM.
Lưu ý: `author_tier.py` được joblib tham chiếu theo đường dẫn `app.ml.author_tier.Featurizer`, không đổi tên hay đổi chỗ.

# app/ai/rag

Hỏi đáp trên bình luận của một phim (route `POST /rag/ask-comments`): lấy bình luận gần câu hỏi nhất bằng embedding, dựng ngữ cảnh rồi gọi LLM.
Đọc `ask_comments.py` trước. Interface retriever / vector store nằm ở `app/ai/retrieval/`, embedding ở `app/ml/embedding.py`.

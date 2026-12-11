# app/services/authors

Job AI nền về tác giả và kênh, chạy trong scheduler. Phần gọi AI dùng `app.ai`; ở đây chỉ điều phối D1, R2, Redis.

| File | Job | Nhịp |
|---|---|---|
| `author_classify.py` | Gắn tầng cho tác giả chưa phân loại (cinemark-db) | 2 phút |
| `author_model.py` | Mô hình phân loại tầng tác giả chạy local (timer `cinemark-author-tier`) | mỗi ngày |
| `channel_niches.py` | Gắn tệp khán giả cho kênh (`channel_profiles`) | 1 giờ |
| `channels.py` | Tách handle / kênh của bài (phải khớp bản TS ở Worker) | |

Cấu hình: `AI_JOBS_ENABLED`, `CLOUDFLARE_D1_APP_DATABASE_ID`, `CLOUDFLARE_D1_CONFIG_DATABASE_ID`.

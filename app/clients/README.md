# app/clients

Các client thực hiện kết nối và chuyển dữ liệu giữa cinemark-api với dịch vụ ngoài. Luồng nghiệp vụ dùng các client này từ `app/services/` và `app/ai/`.

| Thư mục | Nội dung |
|---|---|
| `connectors/` | TMDB, Trakt, OMDb, Google, YouTube, Omar |
| `databases/` | D1 qua HTTP, Redis và R2 qua S3 |
| `utils/` | Kafka, hàng đợi thu thập, Telegram và HTTP dùng chung |

Đọc `databases/d1.py` khi lần theo kết nối D1.

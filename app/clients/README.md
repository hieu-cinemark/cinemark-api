# app/clients

Các client thực hiện kết nối và chuyển dữ liệu giữa cinemark-api với dịch vụ ngoài. Luồng nghiệp vụ dùng các client này từ `app/services/` và `app/ai/`.

| Thư mục | Nội dung |
|---|---|
| `connectors/` | TMDB, Trakt, OMDb, Google, YouTube, Omar và FreeLLM |
| `databases/` | D1 qua HTTP, Redis và R2 qua S3 |
| `mcp/` | Kết nối Cinemark MCP và chuyển schema tool sang LangChain |
| `utils/` | Kafka, hàng đợi thu thập, Telegram và HTTP dùng chung |

Đọc `databases/d1.py` khi lần theo kết nối D1 và `mcp/connect.py` khi lần theo lời gọi công cụ Cinemark.

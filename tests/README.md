# Kiểm thử cinemark-api

Chạy `python -m pytest -q` từ gốc repo. CI chạy `pytest tests/ -q`.

| Thư mục | Nội dung |
|---|---|
| `ai/` | Provider, RAG, truy hồi, task và đồ thị AI |
| `api/`, `clients/` | Hợp đồng HTTP và kết nối dịch vụ |
| `services/`, `repositories/`, `workers/` | Nghiệp vụ, truy vấn D1 và tiến trình nền |
| `contracts/`, `integration/` | Hợp đồng liên repo và kịch bản đi qua nhiều tầng |
| `core/`, `deploy/`, `quality/`, `scripts/` | Cấu hình, điểm vào triển khai, quy ước mã nguồn và công cụ dòng lệnh |
| `support/`, `snapshots/` | Fixture, dữ liệu kiểm thử và kết quả dùng để so sánh |

Đặt test mới theo chức năng của mã được kiểm tra. Fixture chia sẻ nằm ở `support/`. `conftest.py` ở gốc chặn Redis và Telegram thật cũng như tắt các cảnh báo vận hành. Test AI, D1 và MCP tự giả lập phụ thuộc của kịch bản.

Các lệnh kiểm tra thủ công cần dịch vụ thật nằm ở `scripts/tools/smoke_mcp.py` (lệnh con `connection`, `tool`, `llm`, `agent`). Chúng chạy khi gọi trực tiếp bằng `python -m`. Ví dụ kiểm tra kết nối MCP bằng `python -m scripts.tools.smoke_mcp connection`.

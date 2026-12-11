# app/api/routes

Route xác thực, kiểm tra đầu vào, gọi nghiệp vụ và trả phản hồi HTTP. Đọc `app/main.py` để xem các router đang được gắn vào FastAPI và các middleware dùng chung.

| Thư mục | Nội dung |
|---|---|
| `ai/` | Chat trợ lý và RAG |
| `auth/` | Xác thực và làm mới phiên |
| `connectors/` | Route tích hợp phim, metadata và Omar |
| `features/` | Tìm kiếm tư liệu và thống kê |
| `platforms/` | Từ khóa và yêu cầu thu thập theo mạng xã hội |
| `settings/` | `general.py` (tài khoản, proxy, lịch thu thập), `ai.py` (cấu hình AI), `cookies.py` (kiểm tra cookie), `importing.py` (nhập hàng loạt), `ops.py` (vận hành, Omar) |
| `utils/` | Health, tác vụ và log vận hành |

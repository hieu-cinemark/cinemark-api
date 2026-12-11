# app

Mã nguồn của service. `main.py` dựng ứng dụng FastAPI (log, middleware, handler lỗi, router).

Quy ước phụ thuộc: `api` -> `services` -> `repositories` / `clients` / `ai`; `core` dùng được ở mọi tầng.
`workers` là điểm vào của các tiến trình chạy nền, gọi xuống `services`.

## Bốn chỗ tên "settings"

| Đường | Là gì |
|---|---|
| `core/config/` | Cấu hình từ biến môi trường / `.env` (`from app.core.config import settings`) |
| `schemas/settings/` | Kiểu dữ liệu (pydantic) của các cài đặt chỉnh từ dashboard, ví dụ `ProxySettings` |
| `api/routes/settings/` | Route của trang Settings trên dashboard (tài khoản, proxy, AI, nhập hàng loạt, vận hành) |
| `services/accounts/config_db/` | Nơi đọc/ghi cài đặt lưu trong D1 (bảng `proxy_settings`, `omar_api_settings`...) |

# app/services/accounts/config_db

Các bảng cấu hình trên D1 `cinemark-config-db` (xem [docs/config-db-d1.md](../../../../docs/config-db-d1.md)). Truy vấn D1 (SQLAlchemy Core -> `d1_exec`) nằm ở `app/repositories/d1/config/` (`d1_store.py`, `d1_ops.py`, `d1_accounts.py`, `d1_pools.py`); route và service import thẳng các module đó cho việc chỉ đọc/ghi một bảng. Thư mục này CHỈ giữ hàm có logic riêng (cache, trộn mặc định, kẹp giá trị, ghép trường).

## Các file

| File | Việc nó làm |
|---|---|
| `ai_config.py` | Cache `ai_settings` trong tiến trình (xoá khi ghi), `upsert_ai_provider` (key=None thì giữ secret cũ). List/get/delete provider và lịch sử đo độ chính xác gọi thẳng `d1_store`. |
| `proxy_settings.py` | Trộn mặc định `ProxySettings`, `ensure_proxy_settings_complete`, `crawl_setting` (cache 60s), `delete_proxy_provider` (chặn xoá nguồn đang dùng). |
| `omar.py` | `omar_api_key()`, `omar_requests_cap()`, `omar_limits()`, `set_omar_limits()`, `upsert_omar_api_key()`. Đọc dòng cài đặt thô gọi `d1_ops.get_omar_api_settings`. |

Lịch cào, từ khoá lọc, cleanup, discovery: gọi thẳng `app.repositories.d1.config.d1_ops`.

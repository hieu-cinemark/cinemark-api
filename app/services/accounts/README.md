# app/services/accounts

Tài khoản và proxy cào (bảng `platform_accounts`, `platform_proxies` trên D1): đọc/ghi cấu hình, kiểm tra cookie
lúc nhập, User-Agent gốc của phiên, token và sức khoẻ tài khoản.

Truy vấn bảng cấu hình nằm ở `app/repositories/d1/config/`; [config_db/](config_db/README.md) chỉ giữ hàm có logic riêng (cache AI, proxy_settings, Omar).

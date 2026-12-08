# app/services

Nghiệp vụ của service, gọi xuống `repositories`, `clients` và `ai`. Luồng tổng thể và cách sửa: [../../docs/FLOW.md](../../docs/FLOW.md).

| Thư mục | Nội dung |
|---|---|
| `crawl/` | Lịch cào, làn Facebook, hàng đợi, bình luận, trang nguồn, bài booking |
| `ai_jobs/` | Job AI nền: nhãn tác giả, niche kênh, Review Angles, Attack Detection hằng giờ |
| `attack/` | Attack Detection: dấu hiệu chê dồn dập / chê giống nhau, quy tắc trạng thái, bảng `attack_signals` |
| `discovery/` | AI tìm thêm hashtag và câu tìm kiếm |
| `omar/` | Cào TikTok qua Omar API |
| `accounts/` | Tài khoản, proxy, phiên đăng nhập, sức khoẻ tài khoản |
| `relevance/` | Luật độ liên quan, dọn bài không liên quan |
| `reports/` | Report Social Topic |
| `stats/` | Số liệu tổng hợp theo ngày |
| `press/` | Tin báo chí sau công chiếu: Google News/Search, trích bài, gom nguồn, chấm độ liên quan |
| `ops/` | Cảnh báo, số liệu vận hành, đồng bộ cấu hình AI |

Các file lẻ ở gốc (`release_date_check.py`, `youtube_hashtag_stats.py`) là tiện ích nhỏ dùng bởi route và scheduler.

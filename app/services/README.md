# app/services

Nghiệp vụ của service, gọi xuống `repositories`, `clients` và `ai`. Luồng tổng thể và cách sửa: [../../docs/FLOW.md](../../docs/FLOW.md).

| Thư mục | Nội dung |
|---|---|
| `crawl/` | Lịch cào, làn Facebook, hàng đợi, bình luận, trang nguồn, bài booking |
| `authors/` | Job AI nền về tác giả và kênh: tầng tác giả, mô hình local, niche kênh, tách handle |
| `review_angles/` | Review Angles: gom góc nhìn từ bài sau Premiere |
| `hashtags/` | Cào hashtag theo yêu cầu, quy mô hashtag TikTok/YouTube, ưu tiên hashtag cho YouTube |
| `attack/` | Attack Detection (kèm job hằng giờ `attack_detect.py`): dấu hiệu chê dồn dập / chê giống nhau, quy tắc trạng thái, bảng `attack_signals` |
| `discovery/` | AI tìm thêm hashtag và câu tìm kiếm |
| `omar/` | Cào TikTok qua Omar API |
| `accounts/` | Tài khoản, proxy, phiên đăng nhập, sức khoẻ tài khoản |
| `relevance/` | Luật độ liên quan, dọn bài không liên quan |
| `reports/` | Report Social Topic |
| `stats/` | Số liệu tổng hợp theo ngày |
| `press/` | Tin báo chí sau công chiếu: Google News/Search, trích bài, gom nguồn, chấm độ liên quan |
| `ops/` | Cảnh báo, số liệu vận hành, đồng bộ cấu hình AI |

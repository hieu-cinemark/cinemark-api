# app/services/hashtags

Hashtag của phim: cào ngay theo yêu cầu, quy mô hashtag mỗi ngày, ưu tiên hashtag cho YouTube.

| File | Việc nó làm |
|---|---|
| `hashtag.py` | Cào ngay một hashtag TikTok theo yêu cầu (thêm mới / cào lại) và báo tiến độ |
| `tiktok_hashtag_stats.py` | Quy mô hashtag TikTok qua Omar `search_hashtags`: tìm hashtag liên quan (`GET /omar/hashtags/search?q=`) và bản chụp hằng ngày vào `tiktok_hashtag_stats` (tick `omar_hashtag_stats` từ 06:00 giờ Việt Nam; chụp ngay: `python -m scripts.tools.run_now hashtag_stats`) |
| `youtube_hashtag_stats.py` | Quy mô hashtag YouTube, cùng giờ chụp, bảng `youtube_hashtag_stats` (chụp ngay: `python -m scripts.tools.run_now youtube_hashtag_stats`) |
| `youtube_focus.py` | Phim đã có hashtag "#..." đang bật thì bỏ từ khoá chữ của phim đó khỏi lượt xếp job YouTube |

Cinemark Worker đọc hai bảng quy mô cho thẻ "Quy mô trên nền tảng" ở Social Topic (cần ít nhất hai ngày chụp để vẽ mức tăng).

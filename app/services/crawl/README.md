# app/services/crawl

Điều phối việc cào.

| Thư mục | Nội dung |
|---|---|
| `queue/` | `platforms.py` (danh sách nền tảng, chuyển dữ liệu spider-hub sang bảng D1), `task_queue.py`, `crawl_jobs.py`, `refresh_tracker.py` (trạng thái job, hàng đợi, refresh token hiển thị trên dashboard), `crawl_lanes.py` (hạn mức làn Facebook) |
| `sources/` | `source_pages.py`, `watch_pages.py`, `threads_channels.py`, `priority_channels.py`, `channel_profiles.py`: cào theo trang nguồn, trang phim, kênh Threads, kênh ưu tiên, follower |
| `posts/` | `tracked_posts.py`, `public_continuous.py`, `comment_planner.py`, `comment_value.py`, `keyword_yield.py`: bài booking, tác vụ liên tục, chọn bài cào bình luận, hiệu quả từ khoá |

Còn ở gốc: `youtube_focus.py` (ưu tiên hashtag cho YouTube).

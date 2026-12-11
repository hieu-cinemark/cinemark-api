# app/services/stats

Số liệu tổng hợp sẵn cho dashboard: thống kê theo nền tảng / từ khoá theo ngày (`stats_summary.py`) và lịch tính lại
các bảng tổng hợp theo ngày trong `rollup/`.

| Thư mục | Nội dung |
|---|---|
| `rollup/posts/` | `post_rollup.py` (lịch), `post_rollup_core.py` (phần tính thuần) của bảng bài theo phim x nền tảng x ngày |
| `rollup/comments/` | `comment_rollup.py`: lịch tính bảng bình luận theo phim x ngày |
| `rollup/` (gốc) | `constant.py`, `helper.py` (dùng chung), `movie_series.py`, `prefix_sum.py` |

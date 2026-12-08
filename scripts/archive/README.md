# scripts/archive

Script chạy một lần hoặc chạy tay thi thoảng, không còn được systemd, CI, docs vận hành, test hay repo khác tham chiếu
(đã grep ngày 08/12/2026). Giữ lại để tham khảo và chạy lại khi cần: `python -m scripts.archive.<tên>` từ gốc repo.
Các script ở đây không được bảo trì tiếp: vẫn còn lệnh `print` thay vì log theo mã sự kiện.

| File | Làm gì |
|---|---|
| `backfill_tag_icon_stage.py` | Backfill 05/11/2026: gán `audience_stage='hong'` cho bình luận cũ chỉ có tag tên / icon (ingest hiện đã làm cho bình luận mới). |
| `eval_relevance_rules.py` | Đo luật độ liên quan `resolve_relevance` trên bộ 628 bài rà soát tay (độ phủ, độ chính xác, ca sai), dùng khi chỉnh luật 19/11/2026. |
| `review_angles_posted_at.py` | Bù `postedAt` cho ref cũ trong `state.json` của Review Angles (đọc D1 theo id). |
| `discover_hashtags.py` | Chạy tay một lượt AI tìm thêm câu tìm kiếm Facebook/Threads (bình thường scheduler tự chạy mỗi ngày). |
| `mark_trend_posts.py` | Chạy tay việc đánh dấu bài "hưởng ứng trend" (`posts.trend_post`) của phim đang chiếu (scheduler đã có nhịp riêng). |
| `snapshot_youtube_hashtag_stats.py` | Chụp ngay quy mô YouTube của mọi hashtag phim, không chờ job hằng ngày 06:00. |

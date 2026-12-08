# scripts/clusters

Pipeline gom nhóm bình luận cho Social Topic, chạy theo từng phim. Mỗi bước đọc file trung gian của bước trước trong `data/clusters/<movie_id>.*`:

1. `cluster_film_comments.py`: gom cụm bình luận từ embedding (`scripts/jobs/embed_comments.py` ghi trước), chưa đặt tên.
2. `name_clusters.py`: nhờ AI đặt tên cụm.
3. `summarize_clusters.py`: gộp cụm trùng, đếm khen/chê, tổng kết.
4. `publish_clusters.py`: ghi nhóm lên D1 (`comment_cluster_topics`, `comment_cluster_members`).
5. `name_scenes.py`: đặt tên cảnh phim (độc lập với bốn bước trên).

`pipeline.py` chọn phim cần làm lại và chạy bốn bước đầu trong một tiến trình. Điểm vào chạy theo lịch:
`python -m scripts.jobs.topic_clusters` (timer `cinemark-clusters`) và `python -m scripts.jobs.social_topic_reports` (timer `cinemark-reports`).
Đọc `pipeline.py` trước.

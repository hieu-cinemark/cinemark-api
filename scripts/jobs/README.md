# scripts/jobs

Job gán nhãn, tổng hợp và dọn dữ liệu. Phần lớn chạy theo timer trong `deploy/systemd/`; mỗi file có `--help`.

Truy vấn D1 viết bằng SQLAlchemy Core rồi chạy qua `d1_exec` (`app/repositories/d1/sql.py`) - xem
`app/repositories/d1/README.md`. SQL thuần (`d1_query`) chỉ còn ở các câu cần mẹo riêng của D1: DDL/`PRAGMA`, dấu `+`
chặn index (vd. `visobert_label._save`, `aspect_label._save`), và `INSERT ... SELECT ... FROM json_each` (ghi hàng loạt).

## Báo cáo và gom nhóm Social Topic

`social_topic_reports.py` là runner duy nhất, chọn việc bằng `--mode`: `reports` (mặc định, timer `cinemark-reports` 01:30: embed -> gom cụm -> đặt tên
-> tổng kết -> đưa lên D1 -> đặt tên cảnh cho phim đang / vừa chiếu), `clusters` (cùng chuỗi nhưng chạy trong một tiến trình, tối đa 3 phim mỗi
lượt) và `top-topics` (tạo lại report "top 10 topic"). `topic_clusters.py` (timer `cinemark-clusters`, 03:30) là điểm vào mỏng
gọi `social_topic_reports` với mode tương ứng. Các bước nằm ở `scripts/clusters/`; cần embedding trên cùng máy
(`embed_comments`).

## Job gán nhãn

`aspect_label`, `stage_label`, `visobert_label`, `author_tier_label` dùng chung `scripts/common/` (chọn thiết bị, nạp tokenizer, mốc `--days`,
câu UPDATE hàng loạt, log xem thử khi `--dry-run`).

## Lưu ảnh bài viết lên R2

`archive_post_images.py` (backfill tay) và nhịp scheduler `post_image_archive` (`app/workers/scheduler/post_images.py`, mỗi 10 phút, bật bằng
`POST_IMAGE_ARCHIVE_ENABLED=true`) dùng chung `app/services/post_images`: tải ảnh bìa / ảnh đính kèm của bài mới (tối đa 4 ảnh, 15 giây, 8 MB,
chỉ jpeg/png/webp/gif/avif/heic, chỉ https tới CDN trong allow-list, IP công cộng) rồi ghi `media/posts/<platform>/<YYYY-MM>/<post_id>/<n>.<ext>` vào bucket lake (`cinemark-lake`) kèm metadata `post_id`,
`source_url_hash`, `fetched_at`. Trạng thái (cursor, bài đã xong, hàng chờ thử lại) nằm ở Redis `social_crawler:post_image_archive:*`, không thêm cột D1.
Tìm ảnh của một bài: `archive.archived_keys(platform, posted_at, scraped_at, post_id)`.

Giữ tối đa 6 tháng: đặt luật vòng đời R2 một lần (chưa áp dụng):

```
npx wrangler r2 bucket lifecycle add cinemark-lake expire-post-images media/posts/ --expire-days 180
```

Kiểm tra: `npx wrangler r2 bucket lifecycle list cinemark-lake`.

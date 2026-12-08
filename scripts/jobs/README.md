# scripts/jobs

Job gán nhãn, tổng hợp và dọn dữ liệu. Phần lớn chạy theo timer trong `deploy/systemd/`; mỗi file có `--help`.

Truy vấn D1 viết bằng SQLAlchemy Core rồi chạy qua `d1_exec` (`app/repositories/d1/sql.py`) - xem
`app/repositories/d1/README.md`. SQL thuần (`d1_query`) chỉ còn ở các câu cần mẹo riêng của D1: DDL/`PRAGMA`, dấu `+`
chặn index (vd. `visobert_label._save`, `aspect_label._save`), và `INSERT ... SELECT ... FROM json_each` (ghi hàng loạt).

## Báo cáo và gom nhóm Social Topic

`social_topic_reports.py` là runner duy nhất, chọn việc bằng `--mode`: `reports` (mặc định, timer `cinemark-reports` 01:30: embed -> gom cụm -> đặt tên
-> tổng kết -> đưa lên D1 -> đặt tên cảnh cho phim đang / vừa chiếu), `clusters` (cùng chuỗi nhưng chạy trong một tiến trình, tối đa 3 phim mỗi
lượt) và `top-topics` (tạo lại report "top 10 topic"). `topic_clusters.py` (timer `cinemark-clusters`, 03:30) và
`generate_social_topic_reports.py` chỉ là điểm vào mỏng gọi `social_topic_reports` với mode tương ứng. Các bước nằm ở `scripts/clusters/`;
cần embedding trên cùng máy (`embed_comments`).

## Job gán nhãn

`aspect_label`, `stage_label`, `visobert_label`, `author_tier_label` dùng chung `scripts/common/` (chọn thiết bị, nạp tokenizer, mốc `--days`,
câu UPDATE hàng loạt, log xem thử khi `--dry-run`).

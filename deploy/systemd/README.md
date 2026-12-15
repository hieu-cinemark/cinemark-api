# deploy/systemd

| Unit | Việc |
|---|---|
| `cinemark-api-web.service` | API web (uvicorn `app.main:app`, cổng 8000) |
| `cinemark-ingest.service` | Ingest Kafka -> D1 |
| `cinemark-lake-writer.service` | Lưu trữ message Kafka thô lên R2 bronze (`app/workers/lake_writer/main.py`) |
| `cinemark-scheduler.service` | Lịch cào và job nền |
| `cinemark-relabel.service` | Gán lại độ liên quan bài đăng chạy nền (`scripts/jobs/relabel_post_relevance.py`) |
| `cinemark-aspects.timer` | Gán khía cạnh bình luận |
| `cinemark-visobert.timer` | Gán cảm xúc bằng ViSoBERT |
| `cinemark-visuals.timer` | Ảnh bìa bài viết |
| `cinemark-embed.timer` | Embedding e5 bình luận phim đang chiếu, mỗi giờ |
| `cinemark-reports.timer` | Báo cáo Social Topic hằng đêm |
| `cinemark-clusters.timer` | 03:30 hằng đêm: gom cụm -> đặt tên -> tổng kết -> đưa lên D1 cho phim đang chiếu (`scripts/jobs/topic_clusters.py`) |
| `cinemark-author-tier.timer` | 04:30 hằng ngày: gắn tầng tác giả chưa có nhãn bằng mô hình local (`scripts/jobs/author_tier_label.py`) |
| `cinemark-author-retrain.timer` | 02:30 Chủ nhật: train lại mô hình tầng tác giả, chỉ thay khi không tệ hơn (`scripts/jobs/author_tier_retrain.py`) |

Cài một lệnh: `bash deploy/systemd/install_all.sh` (chạy lại sau mỗi deploy là an toàn). Hoặc từng cái bằng `install_<tên>.sh` (cần quyền root).

## Triển model cảm xúc bình luận / giai đoạn mới

Không ghi đè thư mục model đang chạy: chép model mới sang thư mục mới, trỏ biến môi trường tới đó, rollback bằng cách gỡ biến.

1. Chép model vào `/opt/cinemark-api/models/<tên-mới>` (phải có `model.safetensors`, `config.json`, `tokenizer.json`).
2. Thêm vào `/opt/cinemark-api/.env`:
   - `VISOBERT_COMMENT_MODEL_DIR=models/<tên-mới>` - model cảm xúc riêng cho bình luận (trống = dùng chung `VISOBERT_MODEL_DIR` với bài đăng).
   - `STAGE_MODEL_DIR=models/<tên-mới>` - model giai đoạn khán giả (mặc định `models/visobert-stage`).
3. Khởi động lại các process đang giữ model trong bộ nhớ: `systemctl restart cinemark-ingest cinemark-api-web`. Timer `cinemark-visobert` và `cinemark-aspects` nạp lại model mỗi lần chạy nên tự dùng model mới.
4. Gán lại dữ liệu gần đây (xem thử trước, rồi chạy thật), chạy ở thư mục `/opt/cinemark-api`:

```
.venv/bin/python -m scripts.jobs.visobert_label --table comments --days 14 --relabel --dry-run
.venv/bin/python -m scripts.jobs.visobert_label --table comments --days 14 --relabel
.venv/bin/python -m scripts.jobs.stage_label --days 14 --relabel --dry-run
.venv/bin/python -m scripts.jobs.stage_label --days 14 --relabel
```

`--relabel` chỉ ghi đè nhãn do model gán (`sentiment_source='visobert'` / `stage_source='model'`), không đụng nhãn AI, tay hay luật.

Rollback: xoá (hoặc comment) dòng `VISOBERT_COMMENT_MODEL_DIR` / `STAGE_MODEL_DIR` trong `.env`, restart như bước 3, rồi chạy lại hai lệnh gán lại với `--days` tương ứng để đưa nhãn về model cũ. Thư mục model mới giữ nguyên để thử lại.

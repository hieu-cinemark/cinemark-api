# scripts/tools

Công cụ chạy tay: thử nghiệm khía cạnh (`aspect_probe`), backfill, dọn dữ liệu, kéo bản sao D1 về máy. Đọc docstring đầu file
trước khi chạy: nhiều công cụ ghi vào D1 production. Pipeline gom nhóm bình luận đã chuyển sang `scripts/clusters/`;
script chạy một lần xong việc thì xoá, xem lịch sử git.

`run_now.py` là cửa chung để chạy ngay các job của scheduler (kiểm tra tài khoản, vòng bình luận, chụp quy mô hashtag, dọn bài không
liên quan, tìm thêm câu tìm kiếm, đánh dấu bài trend): `python -m scripts.tools.run_now <job> [tuỳ chọn]`, xem docstring đầu file.

## Lọc lại bài chỉ có hashtag / không nhắc phim (`recheck_hashtag_only.py`)

Xét lại bài đang hiển thị theo luật `mention_check` (app/services/relevance/relevance_rules.py), cùng luật ingest đang dùng:

- `before_campaign`: đăng sớm hơn ngày ra rạp 365 ngày -> `not_related`.
- `hashtag_only`: phim chỉ nằm trong hashtag chung (vd. `#memin`), không có hashtag riêng của phim, tên diễn viên, từ điện ảnh
  (cả trong hashtag), hay tác giả hay đăng về phim -> `uncertain` (ẩn).
- `no_mention`: không nhắc phim ở đâu cả và tác giả không hay đăng về phim -> `uncertain` (ẩn).

Chỉ đổi nhãn, không xoá bài, không đổi `movie_id`. Bài booking đang theo dõi (`tracked_posts`) được bỏ qua.

```bash
cd cinemark-api
export TELEGRAM_BOT_TOKEN= TELEGRAM_CHAT_ID=

# 1. Chạy thử (chỉ đọc): số bài sẽ ẩn theo từng phim + bài mẫu
.venv/bin/python -m scripts.tools.recheck_hashtag_only                       # mọi phim
.venv/bin/python -m scripts.tools.recheck_hashtag_only --movie-id <movie_id> --samples 30

# 2. Ghi thật (sao lưu nhãn cũ vào ~/cinemark-ml/relevance_backups/<file>.csv trước mỗi lô)
.venv/bin/python -m scripts.tools.recheck_hashtag_only --apply

# 3. Khôi phục nếu ẩn nhầm (chạy thử rồi thêm --apply)
.venv/bin/python -m scripts.tools.recheck_hashtag_only --revert ~/cinemark-ml/relevance_backups/<file>.csv
.venv/bin/python -m scripts.tools.recheck_hashtag_only --revert ~/cinemark-ml/relevance_backups/<file>.csv --apply
```

Tuỳ chọn khác: `--since YYYY-MM-DD` (chỉ bài đăng từ ngày đó), `--batch` (số bài mỗi trang đọc, mặc định 500; D1 báo quá tải
thì giảm), `--kept-samples` (số mẫu bài được giữ nhờ tên diễn viên / tác giả quen).

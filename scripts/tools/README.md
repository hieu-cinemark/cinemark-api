# scripts/tools

Công cụ chạy tay: thử nghiệm khía cạnh (`aspect_probe`), backfill, dọn dữ liệu, kéo bản sao D1 về máy. Đọc docstring đầu file
trước khi chạy: nhiều công cụ ghi vào D1 production. Pipeline gom nhóm bình luận đã chuyển sang `scripts/clusters/`;
script chạy một lần xong việc thì xoá, xem lịch sử git.

`run_now.py` là cửa chung để chạy ngay các job của scheduler (kiểm tra tài khoản, vòng bình luận, chụp quy mô hashtag, dọn bài không
liên quan, tìm thêm câu tìm kiếm, đánh dấu bài trend): `python -m scripts.tools.run_now <job> [tuỳ chọn]`, xem docstring đầu file.

## Lọc lại bài chỉ có hashtag / không nhắc phim (`relabel.py`)

Một CLI `relabel.py` (`--mode hashtag|recompute|wrongly-shown|lift-hidden|promote-uncertain|restore|revert`, mặc định chỉ in, `--apply` mới ghi) thay cho 3 script cũ `recheck_hashtag_only` / `recompute_movie_relevance` / `relabel_hidden_posts`; mọi mode quyết định nhãn bằng `final_relevance` (app/services/relevance/decide.py), cùng hàm với ingest. Mode `hashtag` xét lại bài đang hiển thị theo luật `mention_check` (app/services/relevance/relevance_rules.py), cùng luật ingest đang dùng:

- `before_campaign`: đăng sớm hơn ngày ra rạp 365 ngày -> `not_related`.
- `hashtag_only`: phim chỉ nằm trong hashtag chung (vd. `#memin`), không có hashtag riêng của phim, tên diễn viên, từ điện ảnh
  (cả trong hashtag), hay tác giả hay đăng về phim -> `uncertain` (ẩn).
- `no_mention`: không nhắc phim ở đâu cả và tác giả không hay đăng về phim -> `uncertain` (ẩn).

Chỉ đổi nhãn, không xoá bài, không đổi `movie_id`. Bài booking đang theo dõi (`tracked_posts`) được bỏ qua.

```bash
cd cinemark-api
export TELEGRAM_BOT_TOKEN= TELEGRAM_CHAT_ID=

# 1. Chạy thử (chỉ đọc): số bài sẽ ẩn theo từng phim + bài mẫu
.venv/bin/python -m scripts.tools.relabel --mode hashtag                       # mọi phim
.venv/bin/python -m scripts.tools.relabel --mode hashtag --movie-id <movie_id> --samples 30

# 2. Ghi thật (sao lưu nhãn cũ vào ~/cinemark-ml/relevance_backups/<file>.csv trước mỗi lô)
.venv/bin/python -m scripts.tools.relabel --mode hashtag --apply

# 3. Khôi phục nếu ẩn nhầm (chạy thử rồi thêm --apply)
.venv/bin/python -m scripts.tools.relabel --mode revert --csv ~/cinemark-ml/relevance_backups/<file>.csv
.venv/bin/python -m scripts.tools.relabel --mode revert --csv ~/cinemark-ml/relevance_backups/<file>.csv --apply
```

Khôi phục CHỌN LỌC sau khi luật được sửa (`--mode restore --csv`, lặp lại được cho nhiều file): với mỗi dòng của CSV sao lưu, chạy lại
luật hiện tại trên bài; bài giờ được giữ VÀ nhãn hiện tại vẫn bằng `new_label` của dòng đó (chưa ai đổi) thì trả về nhãn cũ.
Bài booking `tracked_posts` bị bỏ qua. Mặc định chỉ in số bài theo phim / lý do giữ và bài mẫu (`--samples`); `--apply` ghi và
lưu CSV sao lưu riêng (cùng định dạng, đưa lại được bằng `--mode revert`). Chưa tính "tác giả hay nhắc phim" (affinity).
Chỉ khôi phục từ nhãn ẩn (`uncertain` / `not_related`) về nhãn hiện (`related`, hoặc nhãn rỗng khi bài có `keyword_match` > 0), nên
đưa file `relabel_restore_*.csv` vào cũng không ẩn lại bài. Nhiều file có cùng `post_id` được nối chuỗi (dòng sau có
`old_label` = `new_label` dòng trước) và khôi phục về nhãn cũ nhất; câu `UPDATE` chỉ ghi khi nhãn hiện tại trong D1 vẫn là nhãn
mong đợi, log báo số bài thực sự đổi.

Lưu ý: `--mode restore` và `--mode revert` ghi lại cả `relevance_labeled_at` CŨ, nên các bảng tổng hợp (rollup) tính theo
`relevance_labeled_at` có thể không nhận ra các bài vừa đổi nhãn; cần tính lại rollup của các ngày liên quan nếu số liệu lệch.

```bash
.venv/bin/python -m scripts.tools.relabel --mode restore --csv ~/cinemark-ml/relevance_backups/<file>.csv --samples 30
.venv/bin/python -m scripts.tools.relabel --mode restore --csv ~/cinemark-ml/relevance_backups/<a>.csv --csv ~/cinemark-ml/relevance_backups/<b>.csv --apply
```

Tìm bài job relabel cũ có thể đã hiện nhầm (chạy thử trước, in số bài theo phim + đường dẫn CSV kế hoạch; chỉ `--apply` mới ẩn):

```bash
.venv/bin/python -m scripts.tools.relabel --mode wrongly-shown --labeled-since 2026-12-01
.venv/bin/python -m scripts.tools.relabel --mode wrongly-shown --labeled-since 2026-12-01 --apply
```

Tuỳ chọn khác: `--since YYYY-MM-DD` (chỉ bài đăng từ ngày đó), `--batch` (số bài mỗi trang đọc, mặc định 500; D1 báo quá tải
thì giảm), `--kept-samples` (số mẫu bài được giữ nhờ tên diễn viên / tác giả quen).

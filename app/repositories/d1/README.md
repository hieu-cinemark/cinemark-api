# app/repositories/d1

SQL trên D1 `cinemark-scraper`.

| File / thư mục | Bảng / nội dung |
|---|---|
| `posts/` | Bài viết: `posts.py` (bảng posts + post_engagement_snapshots), `post_filters.py`, `post_matching.py`, `post_raw.py`, `post_rollup.py` (movie_post_daily), `transcripts.py` (post_transcripts) |
| `comments/` | Bình luận: `comments.py`, `comment_hourly.py` (theo giờ cho Attack Detection), `comment_rollup.py` (movie_comment_daily) |
| `hashtags/` | Bản chụp quy mô hashtag: `hashtag_stats.py` (TikTok), `youtube_hashtag_stats.py` |
| `movies/` | Phim và số liệu theo phim: `movies.py` (danh sách, tạo, sửa, tắt, slug), `keywords.py` (từ khoá theo dõi), `overview.py` (số liệu tổng quan dashboard, hashtag đi kèm), `watched_stage.py` (mốc "có thể đã xem phim" bằng SQL) |
| `reports/` | `report_data.py` (dữ liệu báo cáo Social Topic), `press_reviews.py` (tin báo chí sau công chiếu) |
| `authors/` | `author_reputation.py`: uy tín tác giả, danh sách tác giả đáng tin cho luật hashtag |
| `sql.py` | `compile_sql`, `d1_exec`, `d1_insert_many`, `json_values` |
| `tables.py` | tên bảng dùng chung, mỗi tên trỏ tới Table trong `generated_tables.py` |
| `generated_tables.py` | FILE SINH TỰ ĐỘNG: mọi bảng của 3 database D1 với đầy đủ cột (đừng sửa tay) |
| `media_faces.py` | Bảng gom mặt ở database "app" |

Lưu ý: D1 tính tiền và giới hạn theo số dòng đọc. Đọc theo phim nên đi qua index `(movie_id, posted_at)` hoặc chia lô
theo `post_id`; tránh `UPDATE ... WHERE sentiment IS NULL` quét toàn bảng.

## Nơi khai báo bảng (một nguồn duy nhất)

- Bảng D1 được khai báo MỘT chỗ: Drizzle ở `cinemark/apps/api/src/schema` (+ migration bên cinemark); `pnpm db:drift`
  trong `cinemark/apps/api` kiểm tra Drizzle khớp D1 thật.
- Phía Python không gõ tay danh sách cột. `generated_tables.py` được sinh từ schema D1 thật (chỉ đọc, PRAGMA) cho cả 3
  database `scraper`, `app`, `config`. Tên biến trùng giữa các database thì thêm tiền tố database (`scraper_settings`,
  `config_settings`); `TABLE_DATABASE` / `database_of(table)` cho biết bảng thuộc database nào.
- Đổi schema xong (Drizzle + migration đã áp dụng lên D1) thì sinh lại file, từ thư mục gốc cinemark-api:

      .venv/bin/python -m scripts.tools.gen_d1_tables           # ghi lại generated_tables.py
      .venv/bin/python -m scripts.tools.gen_d1_tables --check   # chỉ kiểm tra có lệch D1 thật không

  Test online `tests/repositories/d1/test_generated_tables.py::test_generated_file_matches_live_d1` làm cùng việc (chạy với
  `D1_ONLINE_TESTS=1`).
- Quy tắc: Python không CREATE/ALTER bảng mới. Cần bảng/cột mới thì làm ở Drizzle + migration của cinemark, rồi sinh lại
  file này. Trước khi bật live, xác nhận migration scraper 0001 của cinemark đã thêm cột `movie_post_daily.run`.
- `tables.py` giữ tên import quen thuộc (`posts`, `comments`, `config_settings`...) trỏ vào bảng sinh ra. Module không
  còn tự khai `Table(...)`: cần bảng nào thì thêm một dòng alias vào `tables.py` rồi import từ đó.
- `posts/posts.py` / `comments/comments.py`: gọi qua `post_repo` / `comment_repo` (ví dụ `post_repo.persist_post(...)`), không còn hàm tự do
  bọc ngoài.

## Viết query

Code mới dùng SQLAlchemy Core: bảng lấy từ `tables.py` (trỏ vào `generated_tables.py`), dựng câu bằng `select` / `insert` /
`update` rồi gọi `d1_exec`. SQLAlchemy chỉ dựng câu SQL, việc gửi, thử lại khi D1 quá tải và chọn database vẫn do `d1_query`
làm. Bảng trong Python chỉ để dựng query, schema thật do Drizzle + migrations bên cinemark quản lý; không gọi
`metadata.create_all`. Test cần bảng trong SQLite thì dựng từ bảng sinh ra (`CreateTable(bảng)`), hoặc dùng
`tests/d1_schema.py` (DDL thật của database config, có DEFAULT).

Helper trong `sql.py`:

- `compile_sql(stmt)` -> `(sql, params)`: câu SQL và tham số theo thứ tự `?` (dialect SQLite).
- `d1_exec(stmt, **kwargs)`: chạy câu đã dựng; kwargs của `d1_query` (`database`, `timeout`, `quiet`).
- `d1_insert_many(table, rows, conflict=, update=)`: INSERT nhiều dòng, tự chia lô cho vừa giới hạn 100 tham số của D1.
- `json_values(ids)`: danh sách id cho `cột.in_(...)` đi qua MỘT tham số JSON (`json_each`) - dùng khi danh sách có thể
  dài hơn 90 phần tử, không dùng `.in_(list)` thường.

Viết SQL thuần với `d1_query` (kèm comment một dòng lý do) khi cần mẹo riêng của D1:

- `PRAGMA` đọc schema (`PRAGMA table_info`). KHÔNG viết DDL (`CREATE` / `ALTER`) trong mã runtime.
- Dấu `+` chặn planner dùng index (vd. `+sentiment IS NULL`, `+aspects IS NULL`) - không dựng được bằng SQLAlchemy Core.
- `INSERT ... SELECT ... FROM json_each` / `UNION` (ghi hàng loạt, upsert `channel_profiles` / `channel_niches`).

## Bẫy: biến trùng tên bảng

Tên bảng là tên biến Python rất dễ trùng (`posts`, `comments`, `movies`, `keywords`). Khi biến/tham số trùng tên bảng,
code dùng nhầm biến và lỗi bị `except` nuốt im lặng. Vì vậy import bảng dùng chung với tên khác
(`from app.repositories.d1.tables import posts as posts_table`). Có test `tests/quality/test_no_table_name_shadowing.py` quét
AST toàn bộ `app/` để bắt trường hợp này.

## Khôi phục bảng tổng hợp bài

- Đặt `POST_ROLLUP_MODE=shadow` để chạy đối chiếu. Chỉ tính ngày có trạng thái `matched` là đã khớp. Kiểm tra `live_only` và `shadow_only` khi có `mismatched`. Với `unavailable`, phân biệt thiếu mốc tính (`missing_day`) và lỗi truy vấn (`query_failed`).
- Một ngày được thay trong một batch cùng với `computed_at`. Nếu mất phản hồi, kiểm tra mốc tính và log `post_rollup_day_failed`. Lượt tiếp theo đọc lại mốc từ D1 và chọn ngày còn thiếu hoặc quá hạn. Không xóa dữ liệu để ép chạy lại.
- Quyền ghi nằm trong CONFIG_DB, tách biệt với dữ liệu scraper. Dừng bên ghi cũ và đợi lượt cuối kết thúc trước khi đổi `settings.id = post_rollup_writer`. Python live cần giá trị `python`. Khi quay về Worker, tắt Python live, đợi chạy xong, đặt giá trị `worker` và bảo đảm cron Worker đang bật.

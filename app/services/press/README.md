# app/services/press

Tin báo chí về phim sau công chiếu (gộp từ các file `news_*`, `press_*`, `google_news` trước đây nằm lẻ ở `app/services/`).

| File | Vai trò |
|---|---|
| `google_news.py` | Gọi Google Search / News Light (SerpApi hoặc SearXNG), che key trong log; **đọc file này trước** |
| `press_paging.py` | Phân trang kết quả báo chí cho giao diện |
| `press_groups.py` | Chọn nhóm nguồn cho phân tích, làm giàu nguồn |
| `press_relevance.py` | Chấm độ liên quan của bài báo với phim |
| `news_articles.py` | Tải và trích nội dung bài (trafilatura), dựng `analysis_input` |
| `news_images.py` | Lấy ảnh đại diện bài, kiểm tra nguồn được phép |
| `release_date_check.py` | Đối chiếu ngày chiếu của phim với TMDB (route metadata gọi), chỉ gợi ý |
| `post_release_news.py` | Vòng lấy tin định kỳ cho phim đã khởi chiếu (scheduler gọi `start_tick` / `stop`) |

## Tin sau công chiếu (Google Search + News Light, lưu D1)

Cấu hình `SERPAPI_API_KEY` trong env hoặc `.env` rồi restart web/scheduler.
`SERPAPI_TIMEOUT_SECONDS` mặc định 120 giây. Không cần SDK mới.

- `POST /research/google-search`: tìm trực tiếp, body `{"q":"phim Út Lan 2 đánh giá","gl":"vn","hl":"vi"}`.
  Dùng engine `google`, trả `organic_results` và `top_stories` nếu có.
  Endpoint `/research/google-news` cũ vẫn giữ Google News Light cho client cũ.
- `GET /research/movies/{movie_id}/news`: chỉ đọc bản đã lưu từ D1, trả null khi chưa có.
  Không gọi SerpApi hay Bee khi đọc.
- `POST /research/movies/{movie_id}/news/refresh`: lấy tin đến hạn và lưu D1; không gọi Bee.

Scheduler kiểm tra mỗi giờ và lấy tin cho các phim đang theo dõi, đã khởi chiếu (giờ
Việt Nam), mỗi 72 giờ kể từ lần thành công. Tác vụ chạy nền, không chặn lịch crawl.
Dữ liệu lưu tại bảng `movie_press_reviews` trong D1 dùng chung với Cinemark; mỗi phim
một snapshot hiện tại, có ngày lấy tin/lịch lấy tiếp và trường phân tích Cinemark AI.
Mỗi lượt cập nhật gọi hai engine: Google Search cho organic_results và Google News
Light cho news_results. Giữ đầy đủ một trang mỗi nguồn cho hiển thị; sources chứa
tất cả nguồn duy nhất. analysis_sources chọn riêng tối đa 10 nguồn cân bằng giữa
hai nhóm cho trích xuất và AI. Không dùng top_stories cho tab báo chí.
Tin mới xoá phân tích của snapshot trước. Lỗi lấy tin giữ dữ liệu cũ, giãn retry 1 giờ;
Redis chỉ giữ khoá/cooldown, không còn chứa bản tin. Không tự theo trang kế tiếp. Hiển thị không cắt số bài trong trang API trả về; trafilatura trích nội dung, tác giả và
ngày xuất bản gốc, chuẩn bị sẵn analysis_input trong JSON trước khi gửi Bee. Nội dung
được giới hạn độ dài và đánh dấu fallback khi chỉ có snippet.

Cinemark Worker đọc D1 trực tiếp và gọi Bee từ cấu hình AI của Cinemark khi người dùng
bấm phân tích; cinemark-api không còn endpoint phân tích Bee cho tính năng này.
Bản tin/AI đã lưu không cần URL, key API VPS hoặc SerpApi để xem.

Chạy `cinemark-scheduler` trên VPS (hoặc cấu hình `scheduler_in_web` hiện có). API tự
`CREATE TABLE IF NOT EXISTS`; migration tương ứng ở repo Cinemark:
`scripts/migrations/20261102_movie_press_reviews.sql`.

Cấu hình lần đầu trên VPS:

```sh
cd /opt/cinemark-api
sudo nano .env
# Thêm SERPAPI_API_KEY=<key của bạn>, không có dấu ngoặc nhọn.
sudo systemctl restart cinemark-api-web cinemark-scheduler
```

Nếu chưa có key, đọc bản tin vẫn hoạt động; chưa có dữ liệu thì giao diện báo chờ lần
thu thập đầu tiên. Không commit key vào git.

Tài liệu provider: [Google News Light API](https://serpapi.com/google-news-light-api).

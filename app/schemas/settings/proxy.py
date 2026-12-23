"""Hành vi proxy / cào: ProxySettings và nhà cung cấp proxy (schema API cài đặt)."""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field

from app.core.time import DAY_SECONDS

# Hành vi proxy
# NGUỒN SỰ THẬT DUY NHẤT của cấu hình cào: spider-hub không có giá trị mặc định riêng mà
# chỉ đọc dòng proxy_settings; cinemark-api ghi đủ mọi khoá (mặc định bên dưới) khi khởi
# động (config_db.proxy_settings.ensure_proxy_settings_complete). Lưu thành một object jsonb trong dòng
# singleton proxy_settings (xem config_db.proxy_settings.get_proxy_settings).


class ProxySettings(BaseModel):
    """Mọi cài đặt cào chỉnh được từ dashboard (bảng `proxy_settings`): circuit-breaker proxy, health check, API xoay
    IP, backoff khi hết proxy, TikTok synthetic, số làn/độ sâu cào... Spider-hub đọc lại trong vòng một phút nên
    không cần restart. Thêm khoá mới thì phải thêm cả mặc định ở `social_crawler/db/proxy_settings.py` của
    spider-hub."""

    # Ghim proxy cố định (services/pool.py)
    repin_after_consecutive_failures: int = Field(default=5, ge=1, le=100)
    # Cooldown của circuit-breaker: base * 2^failures, có trần (db/proxies.py)
    cooldown_base_minutes: float = Field(default=5.0, gt=0, le=240)
    cooldown_max_minutes: float = Field(default=120.0, gt=0, le=10080)
    # proxy_health_check.py (cron, mỗi 5 phút)
    health_check_ping_url: str = Field(
        default="https://www.google.com/generate_204", min_length=8, max_length=500, pattern=r"^https?://"
    )
    health_check_timeout_seconds: float = Field(default=10.0, gt=0, le=120)
    health_check_alert_after_failures: int = Field(default=2, ge=1, le=100)
    health_check_streak_ttl_hours: float = Field(default=6.0, gt=0, le=168)
    # API xoay IP của nhà cung cấp (clients/proxy_provider.py của spider-hub)
    provider_request_timeout_seconds: float = Field(default=10.0, gt=0, le=120)
    # Giãn cách tối thiểu giữa hai lần gọi cùng một gói - nhà cung cấp từ chối lời gọi
    # quá dồn dập.
    provider_min_call_interval_seconds: float = Field(default=60.0, ge=0, le=3600)
    provider_max_cooldown_wait_seconds: float = Field(default=120.0, ge=0, le=3600)
    # crawl_request_consumer.py - backoff khi xếp hàng lại lúc cả pool proxy của một nền tảng bị sập
    exhausted_backoff_base_seconds: float = Field(default=30.0, gt=0, le=3600)
    exhausted_backoff_growth_factor: float = Field(default=2.0, ge=1, le=10)
    exhausted_backoff_max_seconds: float = Field(default=300.0, gt=0, le=DAY_SECONDS)
    exhausted_max_requeues: int = Field(default=3, ge=0, le=100)
    # Danh tính khách synthetic của TikTok (spiders/tiktok/client.py)
    tiktok_synthetic_provider: str = Field(default="tiktok_us", min_length=1, max_length=64)
    tiktok_hashtag_max_attempts: int = Field(default=8, ge=1, le=50)
    # Thăm dò quá chỗ TikTok báo hết feed hashtag (17/11/2026, spider-hub .../hashtag_search/probe.py): hasMore=false chỉ là
    # hết của MỘT cursor - gửi cursor lớn hơn vẫn ra video. Số request thăm dò cho mỗi lượt chạy, 0 = tắt.
    tiktok_probe_requests: int = Field(default=30, ge=0, le=500)
    tiktok_comments_max_attempts: int = Field(default=8, ge=1, le=50)
    # Số đoạn đọc thêm sau lượt đọc comment cấp một đầu tiên của một video TikTok (mỗi đoạn dùng danh tính + proxy mới, bắt đầu ở
    # cursor xa hơn để lấy phần TikTok không trả ở lượt đầu). 0 = tắt, chỉ đọc một lượt như trước.
    tiktok_comment_max_segments: int = Field(default=2, ge=0, le=20)
    # Chế độ "app Android" cho comment/list + reply của TikTok (spider-hub, không cần warm_session; 403/rỗng ở trang đầu thì tự về đường web).
    tiktok_comments_android_mode: bool = True
    # Hiệu năng cào (13/11/2026) - spider-hub đọc trong vòng một phút, không cần restart. Đây là nguồn sự thật duy nhất: spider-hub chỉ đọc dòng
    # proxy_settings mà cinemark-api ghi đủ khi khởi động (config_db.proxy_settings.ensure_proxy_settings_complete).
    # Chia làn (spider-hub runtime/lane_budget.py): lanes_total chia đều cho YouTube / page Facebook công khai / kênh Threads /
    # TikTok (mặc định 16 -> mỗi nhóm 4). Bốn số làn youtube_lanes / tiktok_lanes / public_pages_workers / threads_channel_workers
    # đặt > 0 thì nhóm đó dùng số riêng; 0 = tự chia.
    lanes_total: int = Field(default=16, ge=4, le=128)
    youtube_lanes: int = Field(default=0, ge=0, le=64)
    # Số job TikTok chạy cùng lúc trong tiến trình spider-hub (0 = tự chia từ lanes_total); tối đa TIKTOK_MAX_LANES (env, lúc khởi động).
    tiktok_lanes: int = Field(default=0, ge=0, le=64)
    public_pages_workers: int = Field(default=0, ge=0, le=32)
    youtube_filter_concurrency: int = Field(default=6, ge=1, le=12)
    youtube_search_pages: int = Field(default=30, ge=1, le=200)
    youtube_reply_pages: int = Field(default=50, ge=0, le=500)
    public_pages_per_proxy: int = Field(default=3, ge=1, le=10)
    public_pages_gap_seconds: float = Field(default=3.0, ge=0, le=600)
    threads_channel_workers: int = Field(default=0, ge=0, le=16)
    # Bật/tắt trên dashboard (16/11/2026): TikTok mỗi job chạy cả feed hashtag lẫn tìm từ khoá rồi gộp (spider-hub
    # consumer/jobs/search.py); tác vụ public chạy liên tục khi hàng đợi trống - YouTube (crawl/public_continuous.py) và
    # kênh Threads không đăng nhập (crawl/threads_channels.py).
    tiktok_combine_search: bool = True
    youtube_continuous: bool = True
    tiktok_continuous: bool = True
    threads_channels_continuous: bool = True
    # spider-hub consumer/jobs/youtube.py lấy transcript cho video mới (lưu post_transcripts, dùng khi lọc liên quan).
    youtube_transcripts: bool = True
    # Tìm kiếm chữ YouTube hay có rác ở cuối (karaoke, nhạc trùng tên phim): mặc định phim đã có từ khoá hashtag thì chỉ cào
    # hashtag (crawl/youtube_focus.py); bật để cào cả tìm kiếm chữ như trước. Phim chưa có hashtag nào vẫn tìm bằng chữ.
    youtube_text_search: bool = False
    # Phía cinemark-api (scheduler)
    public_pages_queue_target: int = Field(default=20, ge=0, le=500)
    threads_channels_queue_target: int = Field(default=8, ge=0, le=200)
    youtube_comments_per_round: int = Field(default=1000, ge=0, le=10000)
    # Bỏ qua cào bình luận tự động của bài có ít hơn chừng này bình luận (18/11/2026) - mọi lượt tự động: bộ lập lịch bình luận
    # Facebook/Threads/TikTok (app/services/crawl/posts/comment_planner.py), YouTube, hàng đợi bình luận Omar. 0 = tắt (vẫn cần >= 1).
    # Nút cào tay một bài cụ thể không bị chặn.
    comments_min_count: int = Field(default=10, ge=0, le=100000)
    # Mô hình phân loại tầng tác giả chạy local (app/services/authors/author_model.py, 18/11/2026): chỉ tự áp nhãn có xác suất >=
    # ngưỡng này; tác giả chưa chắc để job AI hoặc lần train sau.
    author_model_threshold: float = Field(default=0.9, ge=0.5, le=1.0)
    # Bình luận công khai Facebook (spider-hub spiders/facebook/auth/public_comments.py): proxy `public` ghim theo id.
    public_comments_proxy_id: int = Field(default=29, ge=1)
    # Chạy song song nhiều proxy (02/12/2026): danh sách id proxy cách nhau dấu phẩy, vd "42,43" - mỗi proxy một worker bên spider-hub
    # (consumer/queues.run_public_comments_worker). Rỗng = chỉ dùng public_comments_proxy_id như trước.
    public_comments_proxy_ids: str = Field(default="", max_length=100, pattern=r"^[0-9,\s]*$")
    public_comments_daily_cap: int = Field(default=400, ge=1, le=100000)
    public_comments_interval_seconds: float = Field(default=5.0, ge=1, le=600)
    public_comments_max_requests: int = Field(default=400, ge=1, le=100000)
    # Cào timeline page cho bài booking thiếu (chạy trên Mac): bài booking Facebook chưa có trong D1 -> mỗi page một job page_feed
    # (app/services/crawl/posts/tracked_posts.py). Tắt: không xếp job mới, spider-hub trên Mac cũng không chạy job đang chờ (nằm yên ở
    # crawl_local:facebook). Job chờ quá facebook_page_feed_max_age_hours (giờ, tính từ lúc xếp) thì spider-hub bỏ; 0 = không bỏ.
    facebook_page_feed_enabled: bool = False
    facebook_page_feed_max_age_hours: int = Field(default=36, ge=0, le=720)
    # Hạn mức request Facebook/Threads mỗi tài khoản (spider-hub runtime/search_budget.py, facebook_run_budget.py) - trước 17/11/2026 là
    # biến .env FACEBOOK_*; .env không còn được đọc. Giờ dạng "HH:MM,HH:MM" (giờ Việt Nam); các danh sách số cách nhau dấu phẩy.
    fb_daily_request_cap: int = Field(default=400, ge=0, le=100000)  # 0 = tắt mọi hạn mức ngày
    fb_cap_rest_until: str = Field(default="05:30", pattern=r"^\d{2}:\d{2}$")
    fb_budget_periods: str = Field(default="05:30,12:00,18:00", max_length=200)
    fb_fresh_share: float = Field(default=0.4, ge=0, le=1)
    fb_hourly_request_cap: int = Field(default=0, ge=0, le=100000)
    threads_hourly_request_cap: int = Field(default=0, ge=0, le=100000)
    fb_fresh_periods: str = Field(default="06:00,09:00,12:00,15:00,18:00,21:00", max_length=200)
    fb_deep_periods: str = Field(
        default="06:00,07:00,08:00,09:00,10:00,11:00,12:00,13:00,14:00,15:00,16:00,17:00,18:00,19:00,20:00,21:00,22:00",
        max_length=300,
    )
    fb_new_account_ramp: str = Field(default="0.2,0.4,0.7", max_length=100)
    fb_new_account_daily_cap: int = Field(default=500, ge=0, le=100000)
    fb_restart_daily_caps: str = Field(default="100,150,200,300", max_length=100)
    fb_restart_idle_days: int = Field(default=3, ge=0, le=365)
    fb_run_max_requests: int = Field(default=100, ge=0, le=100000)
    fb_run_max_seconds: int = Field(default=1800, ge=0, le=DAY_SECONDS)
    fb_run_rest_seconds: int = Field(default=900, ge=0, le=DAY_SECONDS)
    # Nhịp job tài khoản Meta (18/11/2026, trước đây env của spider-hub consumer/loop.py): giờ yên lặng, khoảng nghỉ giữa hai job,
    # giờ bỏ job tìm kiếm Facebook nằm chờ quá lâu. spider-hub đọc mỗi job, không cần restart.
    meta_quiet_hours: str = Field(default="23:30-05:30", pattern=r"^(\d{2}:\d{2}-\d{2}:\d{2})?$")
    facebook_job_pause_min_seconds: float = Field(default=30.0, ge=0, le=3600)
    facebook_job_pause_max_seconds: float = Field(default=90.0, ge=0, le=3600)
    facebook_comments_pause_min_seconds: float = Field(default=15.0, ge=0, le=3600)
    facebook_comments_pause_max_seconds: float = Field(default=30.0, ge=0, le=3600)
    threads_job_pause_min_seconds: float = Field(default=10.0, ge=0, le=3600)
    threads_job_pause_max_seconds: float = Field(default=30.0, ge=0, le=3600)
    other_job_pause_min_seconds: float = Field(default=3.0, ge=0, le=3600)
    other_job_pause_max_seconds: float = Field(default=8.0, ge=0, le=3600)
    facebook_stale_job_hours: float = Field(default=6.0, ge=0, le=72)
    facebook_fresh_stale_job_hours: float = Field(default=3.0, ge=0, le=72)
    facebook_deep_stale_job_hours: float = Field(default=2.0, ge=0, le=72)
    # Proxy công khai (không tài khoản) - trước 17/11/2026 là biến .env FB_PUBLIC_PAGES_*, THREADS_CHANNEL_*, FB_LOGGED_OUT_*, ...;
    # .env không còn được đọc, sửa ở Settings › Proxy của dashboard.
    fb_public_discovery_proxy_id: int = Field(default=54, ge=1, le=1000000)
    fb_public_pages_block_strikes: int = Field(default=3, ge=1, le=20)
    fb_public_pages_cooldown_minutes: int = Field(default=120, ge=1, le=1440)
    fb_public_pages_max_pages: int = Field(default=0, ge=0, le=1000)
    fb_public_pages_since_days: int = Field(default=60, ge=1, le=3650)
    fb_public_pages_window_days: int = Field(default=7, ge=0, le=365)
    fb_public_pages_ip_check_seconds: int = Field(default=60, ge=5, le=3600)
    fb_public_pages_request_interval: float = Field(default=3.0, ge=0.0, le=120.0)
    fb_public_pages_max_pace: int = Field(default=8, ge=1, le=64)
    fb_public_pages_min_rest_seconds: int = Field(default=300, ge=0, le=DAY_SECONDS)
    fb_public_pages_doc_id: str = Field(default="", max_length=64)
    fb_public_yield_to_search: bool = False
    threads_channel_since_days: int = Field(default=30, ge=1, le=3650)
    threads_channel_max_pages: int = Field(default=20, ge=1, le=500)
    threads_channel_request_interval: float = Field(default=3.0, ge=0.0, le=120.0)
    threads_channel_cooldown_minutes: int = Field(default=30, ge=1, le=1440)
    threads_channel_rotating_retries: int = Field(default=3, ge=0, le=20)
    fb_logged_out_proxy_ids: str = Field(default="", max_length=200)
    fb_logged_out_delay_seconds: float = Field(default=4.0, ge=0.0, le=120.0)
    fb_logged_out_jitter_seconds: float = Field(default=2.0, ge=0.0, le=60.0)
    fb_logged_out_block_strikes: int = Field(default=3, ge=1, le=20)
    fb_logged_out_cooldown_minutes: int = Field(default=60, ge=1, le=1440)
    youtube_proxy_rest_seconds: int = Field(default=600, ge=10, le=DAY_SECONDS)
    # Núm cào chuyển từ biến môi trường sang dashboard (23/12/2026) - khớp bảng KNOBS của spider-hub (social_crawler/db/knobs.py).
    # Facebook có đăng nhập: giãn cách request (spiders/facebook/auth/graphql_client.py)
    facebook_request_interval_seconds: float = Field(default=5.0, ge=0.0, le=600.0)
    facebook_request_jitter_seconds: float = Field(default=5.0, ge=0.0, le=600.0)
    facebook_long_pause_chance: float = Field(default=0.05, ge=0.0, le=1.0)
    facebook_long_pause_min_seconds: float = Field(default=15.0, ge=0.0, le=3600.0)
    facebook_long_pause_max_seconds: float = Field(default=40.0, ge=0.0, le=3600.0)
    # Facebook: độ sâu / số làn
    facebook_no_new_pages: int = Field(default=10, ge=1, le=1000)
    facebook_lanes: int = Field(default=2, ge=1, le=32)
    facebook_videos_pages: int = Field(default=0, ge=0, le=100)
    facebook_daily_sweep_days: int = Field(default=0, ge=0, le=365)
    facebook_deep_window_days: int = Field(default=7, ge=1, le=365)
    facebook_deep_windows_per_job: int = Field(default=2, ge=1, le=50)
    facebook_deep_floor_days: int = Field(default=365, ge=1, le=3650)
    facebook_deep_empty_windows_done: int = Field(default=4, ge=1, le=100)
    page_feed_overlap_hours: float = Field(default=6.0, ge=0.0, le=168.0)
    # Threads có đăng nhập: giãn cách request + độ sâu
    threads_request_interval_seconds: float = Field(default=2.5, ge=0.0, le=600.0)
    threads_request_jitter_seconds: float = Field(default=2.5, ge=0.0, le=600.0)
    threads_long_pause_chance: float = Field(default=0.05, ge=0.0, le=1.0)
    threads_long_pause_min_seconds: float = Field(default=10.0, ge=0.0, le=3600.0)
    threads_long_pause_max_seconds: float = Field(default=30.0, ge=0.0, le=3600.0)
    threads_max_pages: int = Field(default=130, ge=1, le=1000)
    threads_empty_new_pages: int = Field(default=25, ge=1, le=1000)
    threads_seen_only_pages: int = Field(default=80, ge=1, le=1000)
    # YouTube: các chế độ tìm kiếm (danh sách cách nhau dấu phẩy) + giới hạn cào
    youtube_search_modes: str = Field(
        default="relevance,today,week,month,year,shorts,videos,under4,4to20,over20,view_count,newest",
        max_length=300,
    )
    youtube_seen_only_pages: int = Field(default=5, ge=1, le=100)
    youtube_max_consecutive_junk: int = Field(default=10, ge=0, le=1000)
    youtube_meta_concurrency: int = Field(default=6, ge=1, le=50)
    youtube_comments_max: int = Field(default=1000, ge=1, le=100000)
    youtube_channel_max_videos: int = Field(default=200, ge=1, le=10000)
    youtube_block_rest_seconds: float = Field(default=60.0, ge=1.0, le=3600.0)
    youtube_seen_posts_ttl_seconds: int = Field(default=86400, ge=60, le=2592000)
    youtube_transcript_exit_rest_seconds: int = Field(default=1800, ge=60, le=DAY_SECONDS)
    youtube_transcript_concurrency: int = Field(default=2, ge=1, le=20)


# Một cảnh báo về proxy công khai mà cài đặt đang trỏ tới (xem services/accounts/public_proxy_check.py). Không chứa thông tin đăng nhập.
class ProxySettingWarning(BaseModel):
    key: str
    proxy_id: int
    # missing | disabled | wrong_platform | shared_with_meta
    code: str
    message: str


class ProxySettingsOut(BaseModel):
    values: ProxySettings
    defaults: ProxySettings
    updated_at: datetime | None = None
    warnings: list[ProxySettingWarning] = Field(default_factory=list)


# Cấu hình của nguồn proxy trả về cho trang cài đặt.
class ProxyProviderOut(BaseModel):
    key: str
    # Link đổi IP của nguồn - có thể chứa placeholder {token} / {proxy} / {username} /
    # {password} / {ref}. Xem clients/proxy_provider.py của spider-hub.
    api_url: str
    # Có lưu key (token) trong DB hay chưa - không bao giờ trả về token thô.
    token_set: bool
    updated_at: datetime | None = None
    # Lần spider-hub thực sự gọi nguồn này + kết quả ("ok" / "error: ...").
    last_used_at: datetime | None = None
    last_status: str | None = None
    # Số proxy đang bật thuộc nguồn này (mỗi proxy thuộc đúng một nguồn).
    proxy_count: int = 0


class ProxyProviderUpdate(BaseModel):
    """Cấu hình một nguồn proxy: một link reset + một key. Mọi nhà cung cấp dùng chung
    một cơ chế nên không cần phân loại."""

    api_url: str = Field(min_length=0, max_length=500, pattern=r"^$|^https?://")
    # None/rỗng thì giữ nguyên key đã lưu.
    token: str | None = Field(default=None, max_length=500)

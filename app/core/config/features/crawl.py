"""Lịch và nhịp crawl: ingest song song, Facebook (lane, trang công khai, trang đang chiếu), Threads, YouTube."""

from __future__ import annotations

from pydantic import BaseModel


class CrawlSettings(BaseModel):
    """Lịch và nhịp crawl: ingest song song, Facebook (lane, trang công khai, trang đang chiếu), Threads, YouTube."""

    # Số message ingest xử lý song song mỗi topic (app/workers/ingest_consumer/main.py) - xem comment ở đó.
    ingest_post_concurrency: int = 8
    ingest_comment_concurrency: int = 8

    # Lịch crawl Facebook theo hai phần hạn mức (app/services/crawl/queue/crawl_lanes.py, 27/10/2026): mỗi giờ chạy của lịch là một
    # lượt "bài mới" ("Bài viết gần đây", tới 100 trang - spider dừng sau 10 trang liên tiếp không có bài mới), và mỗi giờ
    # một nhịp "đào bài cũ" xếp job (theo số tài khoản, xem bên dưới) trong khung facebook_deep_hours. Tắt -> lịch cũ
    # (lượt đầu quét 4/60 ngày, lượt sau "gần đây" sâu tới max_pages).
    facebook_crawl_lanes: bool = True

    # Tài khoản thử nghiệm: chỉ các khung giờ crawl_schedules khai báo rõ mới được nạp việc cào Facebook
    # có đăng nhập. Cào sâu hằng giờ / làm mới bài theo dõi hằng ngày phải bật riêng.
    facebook_background_crawl_enabled: bool = False

    # Số job đào mỗi giờ = ceil(số tài khoản FB dùng được x facebook_deep_jobs_per_account_hour), trong
    # [1, facebook_deep_jobs_max_per_hour]. Phần "deep" 300 request/tài khoản/ngày, ~10 request/job, khung 17 giờ
    # -> ~1,8 job/tài khoản/giờ. 0 = tắt nhịp đào.
    facebook_deep_jobs_per_account_hour: float = 2.0
    facebook_deep_jobs_max_per_hour: int = 60
    facebook_deep_hours: str = "06-22"

    # Đọc trang nguồn không đăng nhập: hàng đợi vơi là nạp thêm, spider-hub giới hạn số job song song mỗi proxy.
    facebook_public_pages_enabled: bool = True
    facebook_public_pages_min_gap_minutes: int = 60

    # Kênh Threads đọc không đăng nhập (app/services/crawl/sources/threads_channels.py, spider-hub job threads_channel). Tìm kiếm và
    # bình luận Threads vẫn dùng tài khoản.
    threads_channels_enabled: bool = True
    threads_channel_interval_hours: int = 6

    # Tác vụ public (không tài khoản) chạy liên tục khi hàng đợi trống (16/11/2026, người vận hành chọn - lấy nhiều dữ liệu nhất):
    # - kênh Threads: hết kênh tới hạn thì nạp thêm kênh đã đọc lâu nhất, cách lần xếp trước ít nhất chừng này phút
    #   (giống facebook_public_pages_min_gap_minutes của page Facebook);
    # - YouTube: hàng đợi tìm kiếm + bình luận đều trống thì mỗi nhịp scheduler xếp youtube_continuous_batch phim chạy lâu
    #   nhất, mỗi phim cách lần trước ít nhất youtube_continuous_min_gap_hours giờ.
    # - TikTok: hàng đợi crawl_tiktok:queue, các danh sách đang chạy và khoá job đang chạy đều trống thì mỗi nhịp xếp tìm kiếm cho
    #   tiktok_continuous_batch từ khoá được xếp lâu nhất, mỗi từ khoá cách lần trước ít nhất tiktok_continuous_min_gap_hours giờ.
    # Bật/tắt từng loại ở dashboard (proxy_settings: youtube_continuous, tiktok_continuous, threads_channels_continuous).
    threads_channels_min_gap_minutes: int = 60
    youtube_continuous_batch: int = 3
    youtube_continuous_min_gap_hours: float = 3
    # Mặc định đủ lấp các làn TikTok (TIKTOK_MAX_LANES = 4, mỗi từ khoá một job; dư để làn không chờ giữa hai nhịp).
    tiktok_continuous_batch: int = 8
    tiktok_continuous_min_gap_hours: float = 3

    # Tự thêm tác giả Threads có nhiều bài liên quan (mỗi ngày, không dùng AI); 0 = tắt.
    threads_channels_auto_add: int = 20

    # Giờ (Asia/Ho_Chi_Minh) AI tìm thêm câu tìm kiếm Facebook/Threads và duyệt trang nguồn mỗi ngày
    # (app/services/discovery/query_discovery.py) - trước giờ crawl buổi sáng. Rỗng = tắt. (Phần AI duyệt hashtag TikTok đã bỏ 17/11/2026.)
    hashtag_discovery_time: str = "05:30"

    # Follower kênh TikTok cho trang "Xuất thông tin theo kênh" (app/services/crawl/sources/channel_profiles.py) - mỗi chừng này giờ một lượt.
    channel_profiles_interval_hours: float = 6

    # Quét lại page Facebook của phim đang chiếu cho mục "Đang nổi" (app/services/crawl/sources/watch_pages.py). Mỗi lượt tối đa
    # per_round page, mỗi page max_pages trang bảng tin: ~15 request mỗi lượt, ~6 lượt mỗi ngày ngoài giờ yên lặng của Meta.
    facebook_watch_pages_enabled: bool = True
    facebook_watch_pages_interval_hours: float = 3
    facebook_watch_pages_per_round: int = 15
    facebook_watch_pages_max_pages: int = 5
    facebook_watch_pages_since_days: float = 14

    # Tuổi tối đa (ngày) của cookie xs Facebook; cũ hơn thì coi là vấn đề của phiên (app/services/accounts/cookie_quality.py).
    # Điểm xuất phát, chưa chứng minh là ngưỡng đúng: phiên 376 ngày đã bị Facebook đăng xuất ngay request đầu.
    facebook_cookie_max_age_days: int = 180

    # False: AI tìm câu mới chỉ thêm cho Facebook, không thêm cho Threads (app/services/discovery/query_discovery.py).
    query_discovery_threads: bool = True

    # Mỗi lượt khám phá thêm bù tối đa chừng này câu theo mẫu cho Threads (0 = tắt phần bù).
    query_threads_backfill_per_run: int = 14

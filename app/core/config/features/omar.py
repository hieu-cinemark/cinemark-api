"""Omar TikTok API: nhịp cào hashtag, bình luận, ngân sách request mỗi giờ/phút."""

from __future__ import annotations

from pydantic import BaseModel


class OmarSettings(BaseModel):
    """Omar TikTok API: nhịp cào hashtag, bình luận, ngân sách request mỗi giờ/phút."""

    # Omar TikTok API (dev.omar-thing.site) - nguồn TikTok của cinemark-api: video theo hashtag + bình luận / trả lời. Client:
    # app/clients/omar.py. API key đọc từ bảng omar_api_settings trên D1 (nhập ở dashboard > Settings > Omar), không để
    # trong .env. Base URL ghi đè được trong .env khi cần.
    omar_api_base_url: str = "https://dev.omar-thing.site/api/v1"

    # Lượt cào hashtag TikTok mỗi giờ (app/services/omar/tiktok.py), ở phút này của mỗi giờ (lệch lượt comment ở
    # phút 5). Mỗi hashtag cào tới hết, con trỏ lưu trong Redis. Ngân sách: phần còn lại của hạn mức ngày của gói (GET /usage)
    # trừ omar_daily_reserve để chừa cho chạy tay, trần omar_requests_per_hour (0 = không trần riêng). Hashtag đã cào hết
    # được cào lại từ đầu khi ngày lịch VN của lần xong cách hôm nay >= omar_recrawl_days (mặc định 1: xong tối qua thì sáng nay cào lại, ưu tiên cùng hashtag đang cào). Giới hạn mỗi phút theo gói (Lite 10, Basic 40, Pro 70, Premium+ 150,
    # Enterprise 500) - đọc từ GET /usage mỗi lượt, omar_requests_per_minute chỉ là dự phòng khi không đọc được; trần thấp
    # hơn đặt ở tab Omar.
    omar_round_minute: int = 20
    omar_requests_per_hour: int = 0
    omar_requests_per_minute: int = 10
    omar_daily_reserve: int = 50

    # Số request Omar chạy song song (mỗi worker một hashtag); nhịp bắt đầu vẫn rải theo giới hạn mỗi phút của gói.
    omar_concurrency: int = 8

    # Video Omar đã gửi lên raw_posts trong chừng này giờ thì không gửi lại (0 = luôn gửi) - xem seen.claim_unseen.
    omar_republish_hours: float = 48
    omar_recrawl_days: int = 1

    # Bình luận TikTok qua Omar (app/services/omar/comments.py): mỗi ngày (omar_comments_cadence="daily") hoặc mỗi tuần
    # vào thứ omar_comments_weekday (0 = thứ Hai), lúc omar_comments_time giờ VN, mỗi hashtag lấy omar_comments_top_per_hashtag
    # video đăng trong 7 ngày qua, tương tác cao nhất, cào HẾT bình luận (kèm trả lời nếu omar_comments_replies). Hàng đợi chạy
    # song song với phần hashtag của mỗi lượt Omar. Chạy mỗi ngày thì chỉ lấy video Omar chưa cào, hoặc đã cào nhưng
    # số bình luận tăng từ omar_comments_regrowth_min và từ omar_comments_regrowth_ratio (tỉ lệ) kể từ lần cào.
    omar_comments_cadence: str = "daily"
    omar_comments_regrowth_min: int = 20
    omar_comments_regrowth_ratio: float = 0.3
    omar_comments_weekday: int = 0
    omar_comments_time: str = "01:00"
    omar_comments_top_per_hashtag: int = 100
    omar_comments_replies: bool = True

    # Phần ngân sách mỗi lượt tối đa dành cho hàng đợi bình luận - phần còn lại cho hashtag.
    omar_comments_budget_share: float = 0.5

    # Hashtag không có trên TikTok (trang 1 luôn lỗi 424) được kiểm tra lại sau chừng này giờ.
    omar_missing_recheck_hours: float = 24

    # Nhịp gọi khi cào riêng một hashtag (nút "Thêm hashtag" ở tab Omar) - chừa phần còn lại cho lượt đang chạy.
    omar_manual_requests_per_minute: int = 5

    # Hashtag chưa tới hạn theo ngày VN (omar_recrawl_days) chỉ được cào lại sớm bằng ngân sách dư sau chừng này giờ - cào lại
    # mỗi giờ làm ingest tồn hàng chục nghìn bài cập nhật. Giá trị này KHÔNG chặn quy tắc ngày VN (xong 20:00 hôm qua vẫn được
    # cào lại sáng nay); với mặc định 24 thì cào sớm gần như không xảy ra.
    omar_recrawl_min_hours: float = 24

    # Số liệu tổng video/lượt xem của hashtag (hashtag_info) được làm mới sau chừng này ngày.
    omar_hashtag_info_days: int = 7

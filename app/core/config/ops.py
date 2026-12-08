"""Cảnh báo vận hành qua Telegram, vị trí chạy scheduler và dọn dữ liệu bài không liên quan."""

from __future__ import annotations

from pydantic import BaseModel


class OpsSettings(BaseModel):
    """Cảnh báo vận hành qua Telegram, vị trí chạy scheduler và dọn dữ liệu bài không liên quan."""

    telegram_bot_token: str | None = None
    telegram_chat_id: str | None = None

    # Dọn dữ liệu bài không liên quan hằng ngày (app/services/relevance/cleanup.py), do
    # app/services/crawl/scheduler/ chạy lúc irrelevant_post_purge_time (giờ
    # Asia/Ho_Chi_Minh). Bài gắn nhãn not_related được giữ qua thời gian ân hạn trước để
    # vẫn còn phát hiện được một lượt phân loại sai. Việc giữ các dòng dropped_posts lịch
    # sử đã bỏ - lake writer (app/workers/lake_writer/main.py) giờ lưu trữ mọi quyết định
    # loại bài dưới bronze/entity=decisions/.
    irrelevant_post_purge_enabled: bool = True
    irrelevant_post_purge_time: str = "03:00"
    irrelevant_post_grace_hours: int = 24

    # Cảnh báo vận hành qua Telegram (app/services/ops/ops_alerts.py), scheduler kiểm tra mỗi ops_alerts_interval_minutes.
    # Mỗi cảnh báo chỉ lặp lại sau ops_alert_repeat_hours; hạn mức / hạn gói Omar / chi phí Jev mỗi ngày một lần.
    ops_alerts_enabled: bool = True

    # Bộ lập lịch (app/services/crawl/scheduler/) + bộ lấy mẫu ops chạy TRONG tiến trình web (mặc định, như trước) hay
    # trong service riêng `python -m app.workers.scheduler.main` (một tác vụ nặng của scheduler không còn làm
    # chậm dashboard). Bật service riêng thì đặt SCHEDULER_IN_WEB=false - không bao giờ chạy cả hai cùng lúc.
    scheduler_in_web: bool = True
    ops_alerts_interval_minutes: int = 15
    ops_alert_repeat_hours: float = 6

    # Omar: đã dùng >= chừng này % hạn mức ngày của gói; gói hết hạn trong chừng này ngày (và lần nữa khi còn <= 1 ngày).
    ops_omar_quota_alert_pct: float = 90
    ops_omar_expiry_alert_days: int = 3

    # Chỉ báo hạn mức Omar khi còn ít nhất chừng này giờ tới lúc reset (cạn sớm).
    ops_omar_quota_early_hours: float = 6

    # Omar: tỉ lệ request lỗi của lượt đang/vừa chạy (trong 1 giờ qua), chỉ xét khi đủ số lần gọi tối thiểu.
    ops_omar_error_rate_alert: float = 0.3
    ops_omar_error_min_attempts: int = 50

    # Không có bài TikTok / comment mới (MAX(scraped_at) trên D1) trong chừng này giờ.
    ops_post_drought_hours: float = 6
    ops_comment_drought_hours: float = 6

    # Ví AI hết tiền: cảnh báo nếu lỗi 402/hết số dư gần nhất xảy ra trong chừng này giờ.
    ops_ai_wallet_window_hours: float = 1

"""AI và model nhà trồng (ViSoBERT): bật/tắt, ngưỡng, hạn mức, job AI chuyển từ Worker."""

from __future__ import annotations

from pydantic import BaseModel, SecretStr


class AiSettings(BaseModel):
    """AI và model nhà trồng (ViSoBERT): bật/tắt, ngưỡng, hạn mức, job AI chuyển từ Worker."""

    # Bật các job AI chuyển từ Worker (gắn nhãn tác giả, niche kênh, Review Angles). Tắt = không chạy ở đâu cả.
    ai_jobs_enabled: bool = True

    # Review Angles: số lô AI (24 bài) tối đa mỗi ngày cho mọi phim (phim đang ưu tiên không tính). 16/11/2026: 300 lô không
    # theo kịp - Chị Chị Em Em 3 còn ~15 nghìn bài chưa đọc.
    review_angles_daily_batches: int = 600

    # Nhà cung cấp AI (base_url, api_key, model) và nhà cung cấp đang chọn nằm ở bảng ai_providers / ai_settings trên D1,
    # sửa ở tab AI của dashboard spider-hub - xem app/ai/providers/client.py. Công tắc bật/tắt AI lúc chạy và prompt theo từng
    # task cũng ở tab đó (ai_settings).
    # Model nhà trồng (ViSoBERT fine-tune, app/ml/visobert.py) chạy trước Bee cho cảm xúc bình luận và nội dung bài: đủ
    # chắc từ mức này thì lấy luôn, không gọi Bee. Thư mục model (gitignore, 374MB) - thiếu / thiếu torch thì bỏ qua bước này.
    visobert_enabled: bool = True
    visobert_min_confidence: float = 0.7
    visobert_model_dir: str = "models/visobert-cinemark"
    # Model cảm xúc riêng cho BÌNH LUẬN (VISOBERT_COMMENT_MODEL_DIR): để trống = dùng chung visobert_model_dir với bài đăng.
    # Triển model mới: chép vào thư mục mới rồi trỏ biến này tới đó, gỡ biến để quay lại model cũ.
    visobert_comment_model_dir: str = ""
    # Model giai đoạn khán giả (STAGE_MODEL_DIR) của scripts/jobs/stage_label.py.
    stage_model_dir: str = "models/visobert-stage"
    # Model "Tiêu cực về" (NEGATIVE_TARGET_MODEL_DIR) của scripts/jobs/negative_target_label.py: film / crew / argument.
    negative_target_model_dir: str = "models/visobert-negtarget-20261215-r4"
    visobert_batch_size: int = 32
    # CineSense v2 (app/ml/cinesense.py): một model đa nhiệm thay 3 job ViSoBERT (cảm xúc, giai đoạn, "Tiêu cực về"). Chỉ
    # scripts/jobs/cinesense_label.py nạp; đường dẫn tương đối tính từ gốc repo, chấp nhận tuyệt đối.
    cinesense_model_dir: str = "models/cinesense-v2"
    cinesense_batch_size: int = 32
    # Bật khi CineSense (timer cinemark-cinesense) gán cảm xúc: ingest chỉ gán nhãn luật, để NULL cho job CineSense, không gọi ViSoBERT / AI.
    cinesense_enabled: bool = False

    # Bình luận KHÔNG gọi AI (yêu cầu người dùng): luật -> cache -> ViSoBERT gắn nhãn MỌI câu (bỏ ngưỡng
    # visobert_min_confidence), không Jev/Bee, không lượt AI bổ sung khía cạnh/giai đoạn. Cảm xúc nội dung bài
    # (kind="post") vẫn như cũ. Bật lại = True.
    comment_ai_enabled: bool = False

    # Model độ liên quan của bài (app/ml/visobert_relevance.py) chạy trước AI: lấy luôn khi đủ chắc theo ngưỡng từng nhãn.
    visobert_relevance_enabled: bool = True
    visobert_relevance_model_dir: str = "models/visobert-relevance-relabel"
    visobert_relevance_related_min: float = 0.9
    visobert_relevance_not_related_min: float = 0.95

    # Số lời gọi song song tối đa tới MỖI nhà cung cấp AI trong một tiến trình - xem app/ai/providers/client.py.
    # Service giữ 2; script backfill (scripts/ml/*.py --concurrency) nâng lên trong tiến trình của nó.
    ai_provider_concurrency: int = 2

    # Timeout (giây) cho MỖI request của OpenAI client tới nhà cung cấp AI (app/ai/providers/client.py). Mặc định 600 = giá trị
    # mặc định của SDK, nên hành vi không đổi (timeout kết nối vẫn 5 giây như SDK); giảm xuống nếu muốn lỗi gateway treo hiện ra sớm hơn.
    ai_request_timeout_seconds: float = 600.0

    # Tổng thời gian tối đa (giây) cho MỘT lần gọi AI (app/ai/providers/client.py), tính cả khi kết nối nhỏ giọt dữ liệu (timeout của
    # request chỉ tính từng lần đọc). Quá hạn coi như lỗi tạm thời của nhà cung cấp nên đi theo retry sẵn có.
    ai_call_total_timeout_seconds: float = 90.0

    # AI phân loại độ liên quan của bài lúc ingest (app/ai/tasks/posts/post_relevance.py): tối đa chừng này bài mỗi ngày UTC (mỗi bài
    # khoảng 330 token khi gom lô). Vượt hạn mức thì bài chỉ còn quy tắc dự phòng (relevance_rules.has_film_context). 0 = tắt.
    ai_post_relevance_daily_cap: int = 30000

    # False: ingest KHÔNG hỏi AI độ liên quan mà lưu bài ngay theo tín hiệu phim/từ khoá; scripts/jobs/relabel_post_relevance.py
    # --follow gán lại nhãn ở nền. Dùng khi model chậm (từng làm Kafka tồn hàng chục nghìn message).
    # Mặc định False vì AI đang tạm dừng.
    ai_ingest_relevance: bool = False

    # True: lọc bài liên quan hoàn toàn bằng luật, không AI (relevance_rules.mentions_film_manual/no_diacritics_reason):
    # khớp tên phim / viết tắt / từ khoá thì liên quan, phần chữ không có dấu tiếng Việt thì loại thẳng.
    # scripts/jobs/relabel_post_relevance.py khi đó tạm dừng phần AI; --rules áp luật cho bài đang chờ.
    relevance_rules_only: bool = False
    # Số luồng CPU torch dùng khi nhúng e5 (app/ml/embedding.py).
    embed_threads: int = 2

    # Kết nối trợ lý với MCP của Cinemark Worker.
    cinemark_mcp_url: str = "http://127.0.0.1:8787/api/mcp"
    cinemark_mcp_token: SecretStr | None = None

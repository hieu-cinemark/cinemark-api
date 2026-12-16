"""Bộ khía cạnh và giai đoạn khán giả cố định gán cho từng bình luận.

Dùng chung cho bộ phân loại (`app.ai.tasks.comments.sentiment`), phần tổng hợp report và script đo độ chính xác. Bộ cố định cho
phép so % khen/chê giữa các phim và theo thời gian; chỉ thêm key mới, không đổi tên key cũ vì key đã nằm trong dữ liệu.

Nhãn tiếng Việt khớp nguồn TypeScript (cinemark packages/contracts/src/lib/aspects.ts) qua aspects_snapshot.json; xem
tests/test_aspects_sync.py. Sửa nhãn ở TS rồi chạy scripts/export-aspects-snapshot.mjs để sinh lại snapshot.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

from app.core.time import parse_day, vn_midnight_utc

# key -> (nhãn hiển thị, mô tả cho prompt)
ASPECTS: dict[str, tuple[str, str]] = {
    "dien_xuat": ("Diễn xuất", "cách diễn viên thể hiện vai diễn"),
    "dien_vien": (
        "Dàn diễn viên",
        "việc chọn diễn viên, ngoại hình/độ nổi tiếng/độ hợp vai của diễn viên - không phải chuyện diễn xuất",
    ),
    "kich_ban": ("Kịch bản, cốt truyện", "câu chuyện, cốt truyện, nhịp kể, cái kết, độ logic, lời thoại"),
    "cam_xuc": ("Cảm xúc", "phim có hài, cảm động, đáng sợ, cuốn hút hay không - cảm giác khi xem"),
    "hinh_anh": ("Kỹ xảo, hình ảnh", "hình ảnh, kỹ xảo, quay phim, trang phục, bối cảnh, trang điểm"),
    "am_thanh": ("Âm nhạc, âm thanh", "nhạc phim, âm nhạc, âm thanh"),
    "thong_diep": ("Thông điệp, tính chân thực", "thông điệp/ý nghĩa, độ chính xác về lịch sử hoặc đời thực"),
    "san_phim": ("Sạn, lỗi phim", "sạn, lỗi, lỗi liền mạch, những chi tiết làm mất mạch xem"),
    "quang_ba": ("Trailer, quảng bá", "trailer, poster, truyền thông, sự kiện quảng bá"),
    "rap_ve": ("Giá vé, suất chiếu, rạp", "giá vé, suất chiếu, rạp còn chiếu hay không, phân loại độ tuổi"),
    "di_rap": (
        "Đi xem phim ở rạp",
        (
            "kế hoạch, lời rủ, quyết định đi hoặc không đi rạp xem phim rõ ràng, check-in ở rạp, hoặc đi xem lại; "
            "không phải bài review chỉ nói 'đã xem', và không phải giá vé/suất chiếu/cơ sở vật chất rạp (rap_ve). "
            "Dùng + khi hào hứng/khuyên nên đi, - khi ngại/từ chối, 0 khi chỉ check-in thuần tuý hoặc "
            "lời rủ/câu hỏi không nêu ý kiến"
        ),
    ),
}

# Góc nhìn chỉ dùng cho Review Angles (không gán cho từng bình luận nên không nằm trong ASPECTS).
REVIEW_ONLY_ASPECTS: dict[str, tuple[str, str]] = {
    "nhip_phim": ("Nhịp phim", "nhịp độ của phim"),
    "so_sanh": ("So sánh với phim khác", "so sánh với các phim khác"),
    "khuyen_xem": ("Mức độ khuyên xem", "mức độ khuyên người khác đi xem"),
    "tong_the": ("Đánh giá tổng thể", "đánh giá chung"),
}

# Chủ đề hành vi xem phim không phải điểm khen/chê chất lượng phim trong report.
DISCUSSION_ONLY_ASPECTS = frozenset({"di_rap"})

# Danh mục khía cạnh gửi cho LLM gom góc nhìn (Review Angles): key -> nhãn. Mọi khía cạnh chất lượng phim + các góc riêng,
# không có chủ đề hành vi xem phim (di_rap).
REVIEW_ASPECTS: dict[str, str] = {
    **{key: label for key, (label, _desc) in ASPECTS.items() if key not in DISCUSSION_ONLY_ASPECTS},
    **{key: label for key, (label, _desc) in REVIEW_ONLY_ASPECTS.items()},
}

# Giai đoạn của người viết so với phim.
STAGES: dict[str, tuple[str, str]] = {
    "hong": ("Đang hóng", "CHƯA xem: mong chờ, tò mò, dự định xem hoặc không xem"),
    "da_xem": ("Đã xem", "đã xem phim và nói từ trải nghiệm đó"),
    "khac": ("Khác", "không rõ, tin tức/sự kiện, hoặc không nói về việc xem phim"),
}

POLARITIES = {"+": "khen", "-": "che"}


def parse_aspects(value: Any) -> list[str]:
    """Danh sách "key:+"/"key:-" (thêm "di_rap:0") hợp lệ, không trùng - bỏ mọi thứ ngoài bộ
    ASPECTS (model đôi khi tự đặt key mới). Nhận cả dạng {"a": key, "p": "+"} lẫn chuỗi "key:+"."""

    if not isinstance(value, list):
        return []
    result: list[str] = []

    for item in value:
        if isinstance(item, dict):
            key, polarity = item.get("a") or item.get("aspect"), item.get("p") or item.get("polarity")
        elif isinstance(item, str) and ":" in item:
            key, polarity = item.rsplit(":", 1)
        else:
            continue
        key = str(key).strip().lower()
        polarity = str(polarity).strip()
        tag = f"{key}:{polarity}"
        valid_polarity = polarity in POLARITIES or (key in DISCUSSION_ONLY_ASPECTS and polarity == "0")

        if key in ASPECTS and valid_polarity and tag not in result:
            result.append(tag)

    return result


def parse_stage(value: Any) -> str:
    """Phân tích `stage`."""
    stage = str(value or "").strip().lower()

    return stage if stage in STAGES else "khac"


def aspect_prompt_lines() -> str:
    return "\n".join(f'- "{key}": {desc}' for key, (_label, desc) in ASPECTS.items())


def stage_prompt_lines() -> str:
    return "\n".join(f'- "{key}": {desc}' for key, (_label, desc) in STAGES.items())


# Phim có suất chiếu sớm: người xem sớm nhất xuất hiện từ ngày khởi chiếu - 3 ngày khi chưa khai báo ngày chiếu sớm
# (movie_measure_settings.premiere_date). PHẢI khớp WATCHED_EARLY_DAYS của cinemark (apps/api/src/services/rollup/commentDaily.ts).
WATCHED_EARLY_DAYS = 3


def watched_from(premiere_date: Any, released_at: Any) -> datetime | None:
    """Mốc "có thể đã xem phim" (UTC) = 00:00 giờ VN của ngày chiếu sớm (premiere_date, bỏ qua khi rỗng/hỏng); không có
    thì ngày khởi chiếu - WATCHED_EARLY_DAYS. Phim không có ngày nào -> None (không thể đã xem)."""
    day = parse_day(premiere_date)

    if day is None:
        released = parse_day(released_at)
        day = released - timedelta(days=WATCHED_EARLY_DAYS) if released else None

    if day is None:
        return None

    return vn_midnight_utc(day)


def clamp_stage(stage: str, posted_at: Any, start: datetime | None) -> str:
    """'da_xem' -> 'khac' khi bình luận/bài đăng trước mốc `start` (watched_from) hoặc phim không có mốc (người đó chưa
    thể xem phim này - "Ấm lòng", "phim hay quá" dưới bài về phim chưa chiếu là nói về trailer/phần trước). Nhãn khác và
    posted_at trống/không đọc được giữ nguyên."""

    if stage != "da_xem" or not posted_at:
        return stage

    if isinstance(posted_at, datetime):
        moment = posted_at
    else:
        try:
            moment = datetime.fromisoformat(str(posted_at))
        except ValueError:
            return stage

    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)

    return "khac" if start is None or moment < start else stage

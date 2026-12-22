"""Khớp tên phim theo ranh giới từ + phim "Đất Đỏ" là tên cụm từ thông dụng (22/12/2026).

Gốc lỗi: các luật so chuỗi con trên văn bản đã bỏ hết khoảng trắng nên "đạt doanh" -> "datdoanh" chứa "datdo" (tên phim Đất Đỏ).
"""

from __future__ import annotations

import pytest

from app.core.config import settings
from app.core.text import contains_compact
from app.repositories.d1.posts.post_matching import contains_keyword
from app.services.relevance.relevance_rules import (
    common_phrase_reason,
    film_context_reason,
    mention_check,
    mentions_keyword_or_title,
)
from app.services.relevance.text_rules import extract_hashtags, normalize_title

DAT_DO = {
    "id": "movie_dat_do",
    "slug": "dat-do",
    "title": "Đất Đỏ",
    "director": "Lê Văn Kiệt",
    "cast": None,
    "released_at": "2027-09-02",
    "keywords": ["#datdomovie", "#PhimDatDo"],
}

POSTED = "2026-11-20T10:00:00"


def _compact(text: str, compact: str) -> bool:
    return contains_compact(normalize_title(text), compact, extract_hashtags(text))


@pytest.mark.parametrize(
    "text",
    [
        "PUKA VÀ GIN TUẤN KIỆT CÓ PHIM ĐẠT 207 TỶ",
        "AVENGERS: NGÀY TẬN THẾ ĐẠT DOANH THU MỞ BÁN TRƯỚC ĐẠT MỨC CAO NHẤT LỊCH SỬ",
        "Vinh Danh Hai Bộ Phim Đạt Doanh Thu Hơn 200 Tỉ Đồng",
        "Bí quyết để phim đạt doanh thu trăm tỷ",
    ],
)
def test_dat_doanh_does_not_match_dat_do(text):
    assert _compact(text, "datdo") is False
    assert contains_keyword(text, "Đất Đỏ") is False
    assert mentions_keyword_or_title(text, ["Đất Đỏ"], "Đất Đỏ") is False
    assert film_context_reason(text, DAT_DO, allow_title_hashtag=True) is None
    assert common_phrase_reason(text, DAT_DO) is None
    # Không còn là "đã nhắc phim": bài bị ẩn no_mention (trước đây lọt vì phim_title / film_word).
    assert mention_check(text, DAT_DO, DAT_DO["keywords"], POSTED)[0] == "no_mention"


@pytest.mark.parametrize(
    "text",
    [
        "Phim Đất Đỏ chính thức khai máy",
        "ĐẤT ĐỎ | Diễn viên Pháp tung cú đấm uy lực",
        "đi xem phim dat do ngay thôi",
        "Casting #phimdatdo #datdomovie",
        "Cô gái hát Quốc Ca tại buổi casting phim đất đỏ!!!",
    ],
)
def test_dat_do_phrase_and_hashtag_still_match(text):
    assert contains_keyword(text, "Đất Đỏ") is True
    assert mentions_keyword_or_title(text, DAT_DO["keywords"], "Đất Đỏ") is True


def test_hashtag_keywords_match_only_hashtags():
    assert contains_keyword("Casting #phimdatdo hôm nay", "#PhimDatDo") is True
    assert contains_keyword("Casting #DatDoMovie hôm nay", "#datdomovie") is True
    # Từ khoá dạng hashtag không khớp chữ thường (như trước khi sửa).
    assert contains_keyword("Casting phim đất đỏ hôm nay", "#PhimDatDo") is False


def test_contains_keyword_multi_part_and_elongation():
    assert contains_keyword("Review Bò Sữa Bayyyy cực hay", "Bò Sữa Bay") is True
    assert contains_keyword("Mẹ mình đi xem phim", "Mẹ Mìn") is False
    assert contains_keyword("Hà Nội và phim Đất Đỏ", "Đất Đỏ+Hà Nội") is True
    assert contains_keyword("Hà Nội", "Đất Đỏ+Hà Nội") is False


def test_contains_compact_respects_word_boundaries():
    assert _compact("phim đất đỏ", "datdo") is True
    assert _compact("phimdatdo", "datdo") is False
    assert _compact("#phimdatdo", "datdo") is True
    assert _compact("mặt đất đỏm dáng", "datdo") is False
    assert _compact("quỷ ăn tạng 40", "quyantang4") is False
    assert _compact("quỷ ăn tạng 4", "quyantang4") is True


def test_dat_do_is_common_phrase_movie_by_default():
    assert "dat-do" in settings.common_phrase_movies
    assert "tren-con-duong-moi" in settings.common_phrase_movies
    assert settings.common_phrase_terms_for("dat-do") == ("vo thi sau",)
    assert settings.common_phrase_terms_for("khac") == ()


@pytest.mark.parametrize(
    ("text", "reason"),
    [
        ("Cơ hội hóa thân thành nữ anh hùng Võ Thị Sáu trong phim Đất Đỏ", "phim_title"),
        ("Casting #phimdatdo #datdomovie", "phim_title"),
        ("Ai sẽ đóng vai chính #datdomovie #fyp", "keyword_hashtag"),
        ("Lâm Thanh Nhã thử vai #phimdatdo #levankiet", "director"),
        ("Phần casting ấn tượng của Bảo Nghi #SVMovies #DatDo", "title_hashtag_film_word"),
    ],
)
def test_common_phrase_keeps_film_posts(text, reason):
    assert common_phrase_reason(text, DAT_DO, settings.common_phrase_terms_for("dat-do")) == reason


def test_context_term_keeps_title_hashtag_with_heroine():
    text = "Doãn Hoàng và Kim Khánh #datdo #vothisau #moviesonus"

    assert common_phrase_reason(text, DAT_DO) is None
    assert common_phrase_reason(text, DAT_DO, settings.common_phrase_terms_for("dat-do")) == "title_context_term"


@pytest.mark.parametrize(
    "text",
    [
        "Dự án KĐT Bãi Đất Đỏ Phú Quốc gần trung tâm hội nghị Apec #baidatdo",
        "Bán đất mặt tiền Lê Duẩn TT Đất Đỏ - BRVT. Dự án khu dân cư, diễn viên môi giới",
        "KHU CÔNG NGHIỆP ĐẤT ĐỎ 1000HA - THU HÚT ĐẦU TƯ NƯỚC NGOÀI",
        "Tổng quan về huyện Đất Đỏ BRVT và dự án KDC THƯƠNG MẠI PHƯỚC HỘI",
        "Tình Đất Đỏ Miền Đông - Sáng Tác: Trần Long Ẩn - Trình Bày: Đỗ Mỹ",
        "Nữ Anh Hùng Huyền Thoại Vùng Đất Đỏ Võ Thị Sáu #lichsuvietnam #vothisau",
        "Huyền thoại Đất Đỏ bản thiếu nhi #huyenthoaidatdo",
    ],
)
def test_common_phrase_hides_place_and_everyday_usage(text):
    assert common_phrase_reason(text, DAT_DO, settings.common_phrase_terms_for("dat-do")) is None

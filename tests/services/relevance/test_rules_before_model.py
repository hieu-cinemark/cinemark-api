"""Luật chạy TRƯỚC model: bài luật đã kết luận related thì model không được hỏi nữa (ingest `_ask_ai_verdict`, job gán lại).

Nên các luật chặn bài rác (common_phrase, KNOWN_FRANCHISE_TITLES) phải còn, nếu không bài rác thành related ngay ở luật."""

from __future__ import annotations

import pytest

from app.services.relevance.decide import final_relevance

TCDM = {
    "id": "m_tcdm",
    "slug": "tren-con-duong-moi",
    "title": "Trên Con Đường Mới",
    "director": "Trần Bảo Sơn",
    "cast": '["Huỳnh Kiến An", "Quang Sự"]',
    "released_at": "2027-01-01",
    "keywords": ["#TrenConDuongMoi"],
}
KIEN = {
    "id": "m_kien",
    "slug": "tham-tu-kien-loi-nguyen-hoang-kim",
    "title": "Thám Tử Kiên: Lời Nguyền Hoàng Kim",
    "released_at": "2027-02-06",
    "director": "Victor Vũ",
    "keywords": ["Thám Tử Kiên", "#thamtukien"],
}


def _decide(content: str, movie: dict, posted_at: str, other_titles=()):
    return final_relevance(
        {"content": content, "posted_at": posted_at},
        movie,
        None,
        None,
        platform="tiktok",
        strict=False,
        has_keyword=True,
        keyword_text=movie["keywords"][0],
        other_titles=other_titles,
    )


@pytest.mark.parametrize(
    "content",
    [
        "Chúc em vững bước trên con đường mới",
        "Chúc bạn sớm thành công trên con đường mới @antran37 #capcut",
        "Vĩnh Phúc thênh thang trên con đường mới #congan",
    ],
)
def test_common_phrase_graduation_and_road_sentences_are_uncertain(content: str) -> None:
    ai_relevant, label, _ = _decide(content, TCDM, "2027-01-05T10:00:00+00:00")

    assert ai_relevant is not True
    assert label == "uncertain"


def test_old_kien_part_post_is_uncertain_for_new_film() -> None:
    # Bài về phần trước "Thám Tử Kiên: Kỳ Án Không Đầu" (không có trong bảng movies) không phải của phim mới.
    ai_relevant, label, _ = _decide(
        "Thám Tử Kiên: Kỳ Án Không Đầu xem lại vẫn hay, Thám Tử Kiên đỉnh quá", KIEN, "2027-01-20T10:00:00+00:00"
    )

    assert ai_relevant is not True
    assert label == "uncertain"

"""scripts/tools/recompute_movie_relevance.py: phần tính nhãn (không chạm D1)."""

from __future__ import annotations

from scripts.tools.recompute_movie_relevance import is_displayed, recompute

DAT_DO = {
    "id": "movie_dat_do",
    "slug": "dat-do",
    "title": "Đất Đỏ",
    "director": "Lê Văn Kiệt",
    "cast": None,
    "released_at": "2027-09-02",
    "keywords": ["#datdomovie", "#PhimDatDo"],
}


def _row(content: str, label: str = "related") -> dict:
    return {
        "platform": "tiktok",
        "content": content,
        "posted_at": "2026-11-20T10:00:00",
        "relevance_label": label,
        "relevance_confidence": 0.9,
        "keyword": "#datdomovie",
    }


def test_is_displayed():
    assert is_displayed("related", 0) is True
    assert is_displayed(None, 1) is True
    assert is_displayed(None, 0) is False
    assert is_displayed("uncertain", 1) is False


def test_recompute_hides_dat_doanh_and_keeps_film_post():
    hidden, reason = recompute(_row("AVENGERS: NGÀY TẬN THẾ ĐẠT DOANH THU MỞ BÁN TRƯỚC"), DAT_DO, ())
    kept, _ = recompute(_row("Casting phim Đất Đỏ về nữ anh hùng Võ Thị Sáu #phimdatdo"), DAT_DO, ())

    assert hidden == "uncertain"
    assert reason == "no_mention"
    assert kept == "related"


def test_recompute_hides_place_usage():
    label, reason = recompute(_row("Bán đất mặt tiền TT Đất Đỏ - BRVT, dự án khu dân cư #datdo"), DAT_DO, ())

    assert label == "uncertain"
    assert reason == "common_phrase_no_context"

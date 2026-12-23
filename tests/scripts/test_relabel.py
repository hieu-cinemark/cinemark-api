"""scripts/tools/relabel.py: phần tính nhãn (không chạm D1)."""

from __future__ import annotations

from scripts.tools.relabel import is_displayed, recompute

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


def test_relabel_modes_use_final_relevance_not_private_copies():
    """Mọi mode relabel + ingest dùng cùng một hàm quyết định cuối."""
    from app.services.relevance import decide
    from app.workers.ingest_consumer import main as ingest
    from scripts.tools import relabel

    assert ingest.final_relevance is decide.final_relevance
    assert relabel.final_relevance is decide.final_relevance
    assert not hasattr(ingest, "_final_relevance")


def test_plan_movie_flags_wrongly_shown_posts_for_hiding():
    """Bài đang hiện (related) nhưng luật cổng nói phải ẩn (before_campaign) vào danh sách thay đổi; bài đúng thì không."""
    from scripts.tools.relabel import plan_movie

    movie = {**DAT_DO, "released_at": "2027-09-02"}
    early = {
        **_row("Bánh ngon quá cả nhà ơi #banhngot"),
        "id": "p1",
        "movie_id": "m",
        "posted_at": "2025-01-01T10:00:00",
        "keyword_match": 1,
    }
    good = {
        **_row("Casting phim Đất Đỏ về nữ anh hùng Võ Thị Sáu #phimdatdo"),
        "id": "p2",
        "movie_id": "m",
        "keyword_match": 1,
    }
    plan = plan_movie([early, good], movie, (), set())
    hidden = [change for change in plan["changes"] if change["new_label"] != "related"]

    assert [change["post_id"] for change in hidden] == ["p1"]
    assert hidden[0]["old_label"] == "related"
    assert hidden[0]["new_label"] == "not_related"
    assert hidden[0]["reason"] == "before_campaign"

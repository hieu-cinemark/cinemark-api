"""Ingest và các job/CLI gán lại nhãn phải ra CÙNG một nhãn cho cùng một bài (app/services/relevance/decide.py)."""

import pytest

from app.core.config import settings
from app.services.relevance.decide import final_relevance
from scripts.jobs.relabel_post_relevance import _decide as job_decide
from scripts.tools.relabel import decide as cli_hide_decision
from scripts.tools.relabel import recompute as cli_recompute

MOVIE = {
    "id": "movie_memin",
    "slug": "me-min-giao-keo-voi-quy",
    "title": "Mẹ Mìn: Giao Kèo Với Quỷ",
    "released_at": "2026-11-27",
    "keywords": ["Mẹ Mìn", "#memin", "#phimmemin", "Minh Hằng Mẹ Mìn"],
    "cast": None,
    "director": None,
}

CASES = {
    "normal": (
        "MẸ MÌN: GIAO KÈO VỚI Q.U.Ỷ - Đang chiếu tại rạp #ditheosao_ #phimMeMin",
        "2026-11-30T10:00:00",
        "tiktok",
    ),
    # Đăng sớm hơn ngày chiếu hơn 365 ngày, không nhắc phim -> before_campaign.
    "before_campaign": ("Bánh ngon quá cả nhà ơi #banhngot", "2024-08-03T10:00:00Z", "tiktok"),
    # Phim chỉ nằm trong hashtag chung -> hashtag_only (ẩn yếu).
    "hashtag_only_weak": (
        "Dữ dữ #minhhang #nhatkimanh #rimathanhvy #showbiznhatbao #memin",
        "2026-11-30T10:00:00",
        "tiktok",
    ),
    "no_mention": (
        "Nghe bảo đoàn phim đã nuôi 300 người trong 10 ngày để cook ra mấy cảnh này:",
        "2026-11-30T10:00:00",
        "tiktok",
    ),
}


@pytest.mark.parametrize("name", list(CASES))
def test_ingest_and_relabel_paths_agree(name, monkeypatch):
    monkeypatch.setattr(settings, "relevance_rules_only", False)
    content, posted_at, platform = CASES[name]
    row = {
        "id": "p1",
        "movie_id": MOVIE["id"],
        "platform": platform,
        "content": content,
        "posted_at": posted_at,
        "keyword": "#memin",
        "relevance_label": None,
        "relevance_confidence": None,
    }

    # Đường ingest: gọi thẳng final_relevance như _process_post.
    expected = final_relevance(
        {"content": content, "posted_at": posted_at},
        MOVIE,
        None,
        None,
        platform=platform,
        strict=False,
        has_keyword=True,
        keyword_text="#memin",
        other_titles=(),
    )
    # Đường job relabel_post_relevance (luật trước, chưa gọi AI).
    from_job = job_decide(row, MOVIE, [], None, None, True)
    # Đường CLI relabel (recompute): cùng nhãn với ingest.
    cli_label, _ = cli_recompute(row, MOVIE, ())

    assert from_job == expected

    if expected[0] is True:
        assert cli_label == "related"
    elif expected[0] is False:
        assert cli_label == expected[1]


def test_case_labels_cover_before_campaign_and_hashtag_only():
    """Hai ca bắt buộc: before_campaign -> not_related, chỉ hashtag chung -> uncertain (hashtag_only)."""
    content, posted_at, platform = CASES["before_campaign"]
    ai, label, context = final_relevance(
        {"content": content, "posted_at": posted_at},
        MOVIE,
        None,
        None,
        platform=platform,
        strict=False,
        has_keyword=True,
    )
    assert (ai, label, context) == (False, "not_related", "before_campaign")

    content, posted_at, platform = CASES["hashtag_only_weak"]
    ai, label, context = final_relevance(
        {"content": content, "posted_at": posted_at},
        MOVIE,
        None,
        None,
        platform=platform,
        strict=False,
        has_keyword=True,
    )
    assert (ai, label, context) == (False, "uncertain", "hashtag_only")

    # Chế độ hide-gate của CLI hashtag trả đúng lý do.
    assert (
        cli_hide_decision({"content": content, "posted_at": posted_at, "platform": platform}, MOVIE)[0]
        == "hashtag_only"
    )


NOISE_MOVIE = {
    "id": "movie_nqnm",
    "slug": "nhat-quy-nhi-ma",
    "title": "Nhất Quỷ Nhì Ma",
    "released_at": "2026-11-27",
    "keywords": ["Nhất Quỷ Nhì Ma"],
    "cast": None,
    "director": None,
}


def _noise_args(content: str) -> tuple:
    """Đối số chung cho final_relevance với phim NOISE_MOVIE."""

    return (
        {"content": content, "posted_at": "2026-11-30T10:00:00"},
        NOISE_MOVIE,
        None,
        None,
    )


def test_rules_only_hides_youtube_noise(monkeypatch):
    """Chế độ rules-only: video YouTube rác (phim bộ/văn nghệ) trùng tên phim bị lưu ẩn, không còn nhận manual_rules."""

    monkeypatch.setattr(settings, "relevance_rules_only", True)
    content = "Nhất Quỷ Nhì Ma - Tập 3 [Việt sub]"

    result = final_relevance(*_noise_args(content), platform="youtube", strict=False, has_keyword=True)
    assert result == (False, "uncertain", "youtube_noise")

    # Cùng nội dung ở TikTok thì không phải rác (luật chỉ áp cho YouTube).
    result = final_relevance(*_noise_args(content), platform="tiktok", strict=False, has_keyword=True)
    assert result == (True, "related", "manual_rules")


def test_rules_only_keeps_youtube_film_video(monkeypatch):
    """Video YouTube có dấu hiệu phim thật (trailer) vẫn được nhận dù có từ 'tập'."""

    monkeypatch.setattr(settings, "relevance_rules_only", True)
    content = "Nhất Quỷ Nhì Ma - Official Trailer"

    result = final_relevance(*_noise_args(content), platform="youtube", strict=False, has_keyword=True)
    assert result == (True, "related", "manual_rules")


@pytest.mark.parametrize("rules_only", [False, True])
@pytest.mark.parametrize("name", list(CASES))
def test_promote_decision_is_thin_wrapper(name, rules_only, monkeypatch):
    """promote_decision chỉ là lớp bọc final_relevance: nâng khi và chỉ khi final_relevance cho 'related'."""

    from scripts.tools.relabel import promote_decision

    monkeypatch.setattr(settings, "relevance_rules_only", rules_only)
    content, posted_at, platform = CASES[name]
    row = {"platform": platform, "content": content, "posted_at": posted_at}

    ai, label, context = final_relevance(
        {"content": content, "posted_at": posted_at},
        MOVIE,
        "uncertain",
        None,
        platform=platform,
        strict=settings.is_strict_movie(MOVIE["slug"], platform),
        has_keyword=True,
        keyword_text=None,
        other_titles=(),
    )
    promoted, reason = promote_decision(row, MOVIE, ())

    if ai is True and label == "related":
        assert (promoted, reason) == (True, context or "promoted")
    else:
        assert (promoted, reason) == (False, None)


def test_promote_decision_rules_only_uses_manual_rules(monkeypatch):
    from scripts.tools.relabel import promote_decision

    monkeypatch.setattr(settings, "relevance_rules_only", True)
    row = {"platform": "tiktok", "content": CASES["normal"][0], "posted_at": CASES["normal"][1]}

    assert promote_decision(row, MOVIE, ()) == (True, "manual_rules")

    noisy = {"platform": "youtube", "content": "Nhất Quỷ Nhì Ma - Tập 3 [Việt sub]", "posted_at": "2026-11-30T10:00:00"}
    assert promote_decision(noisy, NOISE_MOVIE, ()) == (False, None)

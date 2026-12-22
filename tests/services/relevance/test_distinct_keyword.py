"""Số phần ở cuối tên ("DUNE: HÀNH TINH CÁT - PHẦN BA") và tín hiệu distinct_keyword của resolve_relevance."""

from __future__ import annotations

import pytest

from app.services.relevance.release_window import franchise_shared_names, part_hashtag_forms, part_phrases
from app.services.relevance.relevance_rules import mentions_distinct_keyword, resolve_relevance

DUNE = {
    "title": "DUNE: HÀNH TINH CÁT - PHẦN BA",
    "slug": "dune-3",
    "keywords": ["DUNE 3", "phim dune 3", "#dune3", "DUNE: HÀNH TINH CÁT - PHẦN BA"],
}

AVENGERS = {
    "title": "Avengers: Doomsday",
    "slug": "avengers-doomsday",
    "keywords": ["Avengers Doomsday", "Avengers: Doomsday", "#avengersdoomsday", "#avengersdoomsday2026"],
}


def _resolve(content: str, movie: dict, **kwargs):
    options = {"has_keyword": True, "strict": False}
    options.update(kwargs)

    return resolve_relevance("uncertain", content, movie, **options)


def test_part_phrases_from_trailing_part_marker() -> None:
    phrases = part_phrases(DUNE["title"])

    assert "dune 3" in phrases
    assert "dune phan 3" in phrases
    assert "dune part 3" in phrases
    assert "dune p3" in phrases

    bases, forms = part_hashtag_forms(DUNE["title"])

    assert "dune" in bases
    assert "dune3" in forms


def test_trailing_part_marker_makes_base_a_shared_name() -> None:
    assert "dune" in franchise_shared_names(DUNE["title"])


def test_no_part_marker_when_last_piece_is_not_a_part() -> None:
    assert part_phrases("Avengers: Doomsday") == ()


@pytest.mark.parametrize(
    "content",
    [
        "Dune 3 Review",
        "Điểm danh các anh em đã xem Dune 3, cho Ad xin chút review phim nhẹ với",
        "Dune 1 se me hizo larga, Dune 3 no sentí las 3 horas.",
        "ver ahora #dune3",
    ],
)
def test_dune_posts_are_related(content: str) -> None:
    relevant, label, context = _resolve(content, DUNE)

    assert relevant is True
    assert label == "related"
    assert context in ("distinct_keyword", "full_title", "keyword_hashtag")


@pytest.mark.parametrize(
    "content",
    [
        "Avengers Doomsday Public Review ✅ #AvengersDoomsday #Doomsday #Marvel",
        "Gordon Ramsay VS Avengers Doomsday #doctordoom #avengersdoomsday",
    ],
)
def test_avengers_posts_are_related(content: str) -> None:
    relevant, label, context = _resolve(content, AVENGERS)

    assert relevant is True
    assert label == "related"
    assert context in ("distinct_keyword", "title_hashtag")


def test_dune_buggy_is_not_related() -> None:
    relevant, _, _ = _resolve("dune buggy rental 3 hours", DUNE)

    assert relevant is False


def test_distinct_keyword_not_allowed_when_strict_or_ambiguous() -> None:
    assert _resolve("Dune 3 Review", DUNE, strict=True)[0] is False
    assert _resolve("Avengers Doomsday Public Review", AVENGERS, full_title_rule=False)[2] != "distinct_keyword"


def test_hashtag_only_keywords_are_not_a_signal() -> None:
    movie = {"title": "Người Được Chọn", "slug": "nguoi-duoc-chon", "keywords": ["#thechosenone"]}
    # Phim tên cụm từ thông dụng nên chạy ở chế độ "chặt" như settings.
    relevant, _, _ = _resolve("#BlessedNotStressed #spirtualbaddie #thechosenone", movie, strict=True)

    assert relevant is False


def test_single_word_keyword_is_not_a_signal() -> None:
    movie = {"title": "Gossip: Thề", "slug": "gossip-the", "keywords": ["gossip"]}
    relevant, _, _ = _resolve("gossip girl rewatch tonight", movie)

    assert relevant is False


def test_shared_franchise_name_is_not_a_signal() -> None:
    movie = {"title": "Chị Chị Em Em 3", "slug": "ccee-3", "keywords": ["#chichiemem", "chi chi em em"]}
    relevant, _, _ = _resolve("Ủa rồi ai phản ai?🫪 #chichiemem #suzustudio #ccee", movie)

    assert relevant is False


def test_unrelated_hashtag_post_is_not_related() -> None:
    movie = {"title": "Huyết Thống", "slug": "huyet-thong", "keywords": ["Huyết Thống"]}
    relevant, _, _ = _resolve("#hoạt huyết thông mạch TW3#xuhuongtiktok", movie)

    assert relevant is False


def test_short_single_word_base_part_phrase_is_not_a_signal() -> None:
    movie = {"title": "Mai 2", "slug": "mai-2", "keywords": ["Mai 2"]}
    # Luật full_title có sẵn vẫn nhận "Mai 2"; ở đây kiểm tra riêng tín hiệu mới nên tắt full_title_rule (phim tên mơ hồ).
    relevant, _, context = _resolve("mai 2 giờ chiều gặp nhé", movie, full_title_rule=False)

    assert relevant is False
    assert context != "distinct_keyword"
    assert mentions_distinct_keyword("mai 2 giờ chiều gặp nhé", movie) is False


def test_accented_film_keyword_does_not_match_unaccented_phrase() -> None:
    movie = {"title": "Địa Đạo: Mặt Trời Trong Bóng Tối", "slug": "dia-dao", "keywords": ["Dia Dao"]}

    assert mentions_distinct_keyword("Tham quan địa đạo Củ Chi", movie) is False
    assert mentions_distinct_keyword("tham quan dia dao Cu Chi", movie) is False


def test_generic_keyword_is_not_a_signal() -> None:
    movie = {"title": "Love Story", "slug": "love-story", "keywords": ["the movie", "review phim"]}

    assert mentions_distinct_keyword("Love the movie", movie) is False
    assert mentions_distinct_keyword("review phim hay quá", movie) is False


def test_dune_and_avengers_keyword_positives() -> None:
    assert mentions_distinct_keyword("Dune 3 Review", DUNE) is True
    assert mentions_distinct_keyword("Avengers Doomsday Public Review", AVENGERS) is True


def test_part_phrase_with_word_inside_base_is_blocked_for_short_base() -> None:
    movie = {"title": "Mai 2", "slug": "mai-2", "keywords": ["Mai 2"]}

    assert mentions_distinct_keyword("mai phần 2 nhé", movie) is False
    assert mentions_distinct_keyword("mai phan 2 nhe", movie) is False


def test_hashtag_tail_only_empty_or_year() -> None:
    assert mentions_distinct_keyword("#dune3000", DUNE) is False
    assert mentions_distinct_keyword("#dune3", DUNE) is True
    assert mentions_distinct_keyword("#dune32026", DUNE) is True

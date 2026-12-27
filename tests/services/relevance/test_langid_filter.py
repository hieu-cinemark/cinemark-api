"""Lọc ngôn ngữ: chỉ loại khi chắc (py3langid khác vi với xác suất >= 0,80, hoặc chữ không Latinh), không loại tiếng Việt có/không dấu."""

import pytest

from app.services.relevance.text_rules import foreign_language_reason


@pytest.mark.parametrize(
    "text",
    [
        "phim hay qua",
        "mn oi phim co hay ko",
        "trailer Dune 3 đỉnh quá",
        "Dune 3 hay vãi chưởng #dune3 https://example.com",
        "#dune3 #avengers",
        "Dune 3",
        "",
        None,
    ],
)
def test_vietnamese_or_undecided_posts_are_kept(text):
    assert foreign_language_reason(text) is None


@pytest.mark.parametrize(
    "text",
    [
        "Avengers Doomsday review: remember when you were a kid and watched the first movie?",
        "Que buena película esta, la vi anoche con mis amigos y el héroe es increíble",
        "Cette película est vraiment très bien, je l'ai vue hier soir avec mes amis à Paris",
        "Esse filme é muito bom, assisti ontem à noite com meus amigos e adorei demais",
        "ผมไปดูหนังเรื่องนี้มาเมื่อวานสนุกมากเลยครับ แนะนำให้ไปดูกัน",
    ],
)
def test_foreign_posts_are_dropped_even_with_film_words_or_accents(text):
    reason = foreign_language_reason(text)

    assert reason is not None
    assert reason.startswith("langid=") or reason == "non_latin_script"


def test_thai_is_flagged_as_non_latin_script():
    assert foreign_language_reason("ผมไปดูหนังเรื่องนี้มาเมื่อวานสนุกมากเลยครับ แนะนำให้ไปดูกัน") == "non_latin_script"


def test_english_review_gets_langid_reason():
    assert (
        foreign_language_reason("Avengers Doomsday review: remember when you were a kid and watched it") == "langid=en"
    )


def test_short_caption_is_not_decided():
    assert foreign_language_reason("great movie") is None


@pytest.mark.parametrize(
    "text",
    [
        "Hôm qua mình đi xem phim ở rạp, phim hay lắm mọi người nên đi xem nhé",
        "hom qua minh di xem phim o rap, phim hay lam moi nguoi nen di xem nhe",
        "Mình vừa xem Avengers Doomsday xong, hay quá trời luôn mọi người ơi",
        "mn oi phim Avengers Doomsday ko hay nhu minh nghi, buon qua di thoi",
        "Review Avengers Doomsday and the new trailer, phim này đỉnh thật sự luôn",
        "😂😂😂😂😂😂😂😂😂😂😂😂😂😂😂😂😂😂😂😂😂😂😂😂",
        "[Nhãn dán] [Sticker] [Nhãn dán] [Sticker] #phim #rap",
        "#dune3 #avengers #phimhay #review #trailer #xemphim #cinema #movie",
    ],
)
def test_vietnamese_mixed_short_and_empty_texts_are_kept(text):
    assert foreign_language_reason(text) is None


def test_spanish_accent_does_not_count_as_vietnamese():
    assert (
        foreign_language_reason("Que buena película esta, la vi anoche con mis amigos y el héroe es increíble")
        is not None
    )


def test_sticker_label_is_not_counted_as_letters():
    assert foreign_language_reason("[Sticker de gato] [Sticker de perro] [Sticker de pajaro] hola") is None


@pytest.mark.parametrize(
    "text, language",
    [
        ("Esta película es muy buena, estuve anoche", "es"),
        ("this movie was really great, loved it", "en"),
        ("ผมไปดูหนังเรื่องนี้มาเมื่อวานสนุกมากเลยครับ", "th"),
    ],
)
def test_platform_language_drops_only_when_langid_agrees(text, language):
    assert foreign_language_reason(text, language) == f"platform_language={language}"


@pytest.mark.parametrize("language", ["vi", "un", "und", "", None])
def test_platform_language_vi_or_unknown_does_not_drop(language):
    assert foreign_language_reason("lovely trailer", language) is None


@pytest.mark.parametrize(
    "text, language",
    [
        # py3langid chỉ đoán lệch với xác suất thấp, không đồng ý chắc với tag nền tảng: giữ.
        ("toan bo dien vien deu xuat sac", "en"),
        ("Kaity Nguyen", "en"),
        ("mong c lm ray gunn", "en"),
        ("Ui zui qaaa", "en"),
        ("Victor Vu", "en"),
        ("Galaxy Cinema Nguyen Du", "en"),
        ("Ê ê ê ê ê ê ê ê", "en"),
        # Đánh đổi có chủ ý: chữ ngắn, py3langid xác suất 0,33 cho "en" nên không đủ tin để loại.
        ("lovely trailer", "en"),
        ("Phim này hay quá", "en"),
        ("Phim này hay quá", "es"),
        ("Hay quá trời luôn", "en"),
        ("Cảnh quay đẹp quá, xem mà ám ảnh", "es"),
        ("ok hay", "en"),
        ("#memin #fyp", "es"),
        ("Phim này hay quá đẹp", "en"),
        ("phim hay lam ne", "en"),
    ],
)
def test_short_vietnamese_with_wrong_platform_tag_is_kept(text, language):
    assert foreign_language_reason(text, language) is None


@pytest.mark.parametrize(
    "text, language",
    [
        # Đánh đổi có chủ ý: giữ nhiều dữ liệu hơn; chữ ngắn hoặc py3langid không chắc thì để luật liên quan / AI phía sau xử lý.
        ("que no ocurra eso por favor #fiesta #astonmartin #gerardromero #memin #f1", None),
        ("abis nonton dune 3, gua ngeri keceplosan banget sumpah", None),
        ("Que buena pelicula esta, la vi anoche con mis amigos", None),
        ("#memin #fyp", "es"),
    ],
)
def test_low_confidence_foreign_texts_are_intentionally_kept(text, language):
    assert foreign_language_reason(text, language) is None

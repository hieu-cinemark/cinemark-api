"""Chỉ nhận bài tiếng Việt: bài không dấu, đủ dài mà py3langid không cho là tiếng Việt thì bị loại (kể cả khi có từ vựng phim)."""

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
        "abis nonton dune 3, gua ngeri keceplosan banget sumpah",
        "Que buena pelicula esta, la vi anoche con mis amigos",
    ],
)
def test_foreign_posts_are_dropped_even_with_film_words(text):
    reason = foreign_language_reason(text)

    assert reason is not None
    assert reason.startswith("langid=") or reason == "foreign_function_words"


def test_english_review_gets_langid_reason():
    assert (
        foreign_language_reason("Avengers Doomsday review: remember when you were a kid and watched it") == "langid=en"
    )


def test_short_caption_is_not_decided():
    assert foreign_language_reason("great movie") is None

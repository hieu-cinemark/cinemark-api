"""Lọc ngôn ngữ: chỉ loại khi chắc (py3langid khác vi với xác suất >= 0,80, hoặc chữ không Latinh), không loại tiếng Việt có/không dấu."""

import pytest

from app.services.relevance.text_rules import (
    _COLLISION_WORDS,
    _VI_STRONG_PLAIN_WORDS,
    _is_vi_hashtag,
    _is_vi_syllable,
    _vi_syllable_share,
    foreign_film_reason,
    foreign_language_reason,
)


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
    assert reason.startswith("langid=") or reason in ("non_latin_script", "no_vietnamese_signal")


def test_thai_is_flagged_as_non_latin_script():
    assert foreign_language_reason("ผมไปดูหนังเรื่องนี้มาเมื่อวานสนุกมากเลยครับ แนะนำให้ไปดูกัน") == "non_latin_script"


def test_english_review_gets_no_vietnamese_signal_reason():
    text = "Avengers Doomsday review: remember when you were a kid and watched it"

    assert foreign_language_reason(text) == "no_vietnamese_signal"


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
        ("#memin #fyp", "es"),
    ],
)
def test_low_confidence_foreign_texts_are_intentionally_kept(text, language):
    assert foreign_language_reason(text, language) is None


@pytest.mark.parametrize(
    "text",
    [
        "Anya Taylor-Joy in Givenchy for premiere of Dune 3.  Styled by Law #anyataylorjoy",
        "Sam Richardson Is Dean Songbird in Angry Birds 3",
        "Angry Birds 3 | 7 de enero, solo en cines",
        "Avengers Doomsday Leaked Steve Rogers Trailer #avengersdoomsday",
        "Primeiro trailer de Avengers : Doomsday. #avengers #viral",
    ],
)
def test_long_texts_without_vietnamese_signal_are_dropped(text):
    assert foreign_language_reason(text) is not None


@pytest.mark.parametrize(
    "text",
    [
        "Ôiiiiiiiiiii 555555",
        "âhhahahahahahhaha #chichiemem3",
        "virallllllllll giùmmmmm",
        "Tóm Tắt Cốt Truyện Dune 3 Điều Gì Xảy Ra Sau Dune 2?",
        "review phim nay hay lam nha moi nguoi",
        "lovely trailer",
    ],
)
def test_texts_with_vietnamese_signal_or_short_are_kept(text):
    assert foreign_language_reason(text) is None


@pytest.mark.parametrize(
    "text, language",
    [
        ("PHIM ANGRY BIRDS 3 | SUẤT CHIẾU ĐẶC BIỆT", None),
        ("Angry Birds 3 review phim hay lam", None),
        ("Angry Birds 3 edit", "vi"),
        ("Angry Birds 3 edit", " VI "),
    ],
)
def test_foreign_film_posts_with_vietnamese_evidence_are_kept(text, language):
    assert foreign_film_reason(text, language) is None


@pytest.mark.parametrize(
    "text",
    [
        "#sonic #angrybirds3 #fyp",
        "Angry Birds 3 Trailer Final Oficial 4K",
        "Dooms Day - avengers fanbase content",
        "",
        None,
    ],
)
def test_foreign_film_posts_without_vietnamese_evidence_are_dropped(text):
    assert foreign_film_reason(text) == "foreign_film_no_vietnamese_signal"


@pytest.mark.parametrize(
    "text",
    [
        "que no ocurra eso por favor #fiesta #astonmartin #gerardromero #memin #f1",
        "abis nonton dune 3, gua ngeri keceplosan banget sumpah",
        "Que buena pelicula esta, la vi anoche con mis amigos",
    ],
)
def test_low_confidence_foreign_texts_without_vietnamese_signal_are_dropped(text):
    assert foreign_language_reason(text) == "no_vietnamese_signal"


@pytest.mark.parametrize("word", ["toan", "dien", "vien", "deu", "xuat", "sac", "nguyen", "nghieng", "quyet", "gi"])
def test_vietnamese_syllables_are_recognised(word):
    assert _is_vi_syllable(word)


@pytest.mark.parametrize("word", ["galaxy", "cinema", "trailer", "film", "for", "fue", ""])
def test_non_vietnamese_words_are_not_syllables(word):
    assert not _is_vi_syllable(word)


def test_syllable_share_ignores_single_letter_words():
    assert _vi_syllable_share(["a", "toan", "galaxy"]) == 0.5
    assert _vi_syllable_share(["a"]) == 0.0


@pytest.mark.parametrize(
    "text",
    [
        "#xuhuong #phimhay #angrybirds3 #fyp",
        "#angrybirds3 #phimhay",
        "Angry Birds 3 #TikTokGiaiTri",
        "Angry Birds 3 #LotteCinema",
    ],
)
def test_foreign_film_posts_with_vietnamese_hashtags_are_kept(text):
    assert foreign_film_reason(text) is None


def test_foreign_film_ambiguous_words_are_not_vietnamese_evidence():
    assert foreign_film_reason("the la con so 4K can do") == "foreign_film_no_vietnamese_signal"


@pytest.mark.parametrize(
    "text",
    [
        "Angry Birds 3 Trailer Final Oficial 4K",
        "La pelicula con mi hermano fue genial ayer",
    ],
)
def test_ambiguous_or_single_letter_words_do_not_keep_foreign_text(text):
    assert foreign_language_reason(text) is not None


@pytest.mark.parametrize(
    "text",
    [
        "toan bo dien vien deu xuat sac",
        "Galaxy Cinema Nguyen Du",
        "review phim nay hay lam nha moi nguoi",
    ],
)
def test_no_diacritics_vietnamese_is_still_kept(text):
    assert foreign_language_reason(text) is None


@pytest.mark.parametrize("word", ["dzui", "zui", "wa", "fai", "jo"])
def test_teen_code_onsets_are_syllables(word):
    assert _is_vi_syllable(word)


@pytest.mark.parametrize("text", ["dzui qua di", "zui wa"])
def test_teen_code_texts_are_kept(text):
    assert foreign_language_reason(text) is None


# Trích ba bài prod (28/12/2026): mô tả YouTube dài của phim nước ngoài lọt vì đúng một từ trùng tiếng Việt.
_LONG_ENGLISH = (
    "Avengers: Doomsday is one of the most anticipated Marvel movies, and today we're discussing the latest opening scene "
    "leaks, rumored post-credit scene, Doctor Doom theories, and major connections. Could the opening scene reveal the "
    "biggest twist in Marvel Cinematic Universe history? What could happen in the post-credit scene? Subscribe for more "
    "Marvel news, trailer breakdowns, hidden details and fan theories every single week on this channel. "
)
_LONG_PORTUGUESE = (
    "Deixa o like e se inscreve. Este vídeo é um edit transformativo, não temos os direitos sobre as cenas, que são dos "
    "respectivos donos. O uso é permitido para fins como crítica, comentário, reportagem, ensino e pesquisa. Não há "
    "intenção de infringir os direitos autorais, apenas divertir os fãs da Marvel que não param de esperar o filme. "
)
_LONG_NO_DIACRITICS = (
    "Hom qua minh di xem Avengers Doomsday o rap, phim hay lam moi nguoi nen di xem nhe. Ky xao dinh, noi dung cuon, "
    "am thanh song dong, ngoi xem ma noi da ga luon. Ai chua xem thi tranh thu ra rap di, dung de bi spoil roi lai "
    "buon. Doan cuoi bat ngo lam, minh ngoi nan lai cho het after credit moi ve. Cham diem chin tren muoi cho phim "
    "nay, se di xem lai lan nua voi gia dinh vao cuoi tuan."
)


@pytest.mark.parametrize(
    "text",
    [
        _LONG_ENGLISH + "Marvel vs DC",
        _LONG_ENGLISH + "No ad here",
        _LONG_PORTUGUESE,
        "Marvel & DC theories, superhero stories",
        "angry birds 3 ad on tv",
    ],
)
def test_foreign_film_collision_words_alone_are_not_vietnamese_evidence(text):
    assert foreign_film_reason(text) == "foreign_film_no_vietnamese_signal"


def test_foreign_film_long_text_needs_two_clear_words():
    assert sum(1 for ch in _LONG_ENGLISH if ch.isalpha()) >= 300
    assert foreign_film_reason(_LONG_ENGLISH + "xem") == "foreign_film_no_vietnamese_signal"
    assert foreign_film_reason(_LONG_ENGLISH + "xem phim") is None


@pytest.mark.parametrize(
    "text",
    [
        "dc chưa mn",
        "ad ơi cho hỏi",
        "sao phim này hay vậy",
        "review phim nay hay lam nha moi nguoi",
        "sao hay ko dc",
        _LONG_NO_DIACRITICS,
    ],
)
def test_vietnamese_with_collision_words_is_kept(text):
    assert foreign_film_reason(text) is None
    assert foreign_language_reason(text) is None


def test_collision_words_are_all_strong_words():
    assert _COLLISION_WORDS <= _VI_STRONG_PLAIN_WORDS


_HASHTAGS_AND_CREDITS = "#RHYDER #AnhTuAtus #showbizgenz  #AnMangXemHoanHao \u00a9\ufe0fGiangnguyen6347 \u00a9\ufe0fmow.dt \u00a9\ufe0ftunxixon"
_HASHTAG_AND_LYRICS = "#quytuvuotgiau  𝕯𝖔𝖑𝖑𝖆𝖗 𝖇𝖎𝖑𝖑𝖘, 𝖉𝖔𝖑𝖑𝖆𝖗 𝖇𝖎𝖑𝖑𝖘 💵💵💵 𝕶𝖊𝖊𝖕 𝖔𝖓 𝖋𝖆𝖑𝖑𝖎𝖓𝖌 𝖋𝖔𝖗 𝖒𝖊"


@pytest.mark.parametrize("language", [None, "en"])
@pytest.mark.parametrize("text", [_HASHTAGS_AND_CREDITS, _HASHTAG_AND_LYRICS, "Tr Quynh Anh dm bcvlllll =)))))"])
def test_vietnamese_hashtags_and_emoticons_are_kept(text, language):
    assert foreign_language_reason(text, language) is None
    assert foreign_film_reason(text, language) is None


@pytest.mark.parametrize(
    "tag",
    [
        "AnMangXemHoanHao",
        "quytuvuotgiau",
        "traibuonnguoi",
        "hoanghaucuoicung",
        "nghihesonghihuu",
        "chuyencuanhatoi",
    ],
)
def test_run_together_vietnamese_hashtags_are_recognised(tag):
    assert _is_vi_hashtag(tag)


@pytest.mark.parametrize(
    "tag",
    [
        "avengersdoomsday",
        "marvel",
        "pelicula",
        "captainamerica",
        "timotheechalamet",
        "IronMan",
        "jumanjimovie",
        "banana",
        "thorodinson",
        "trendingedit",
        "upcomingmovie",
        "anthonymackie",
        "trendingvideo",
        "channingtatum",
        "TheComicCut",
        "Santhanam",
        "thesentry",
        "entretenimiento",
        "ธี่หยด",
        "",
    ],
)
def test_foreign_hashtags_are_not_vietnamese(tag):
    assert not _is_vi_hashtag(tag)


def test_foreign_film_foreign_hashtags_are_still_dropped():
    assert foreign_film_reason("#avengersdoomsday #marvel") == "foreign_film_no_vietnamese_signal"


def test_foreign_film_english_youtube_post_with_splittable_hashtag_is_dropped():
    text = "Thor vs Loki S2  Tags: #marvel #mcu #thorodinson #avengersdoomsday"

    assert foreign_film_reason(text) == "foreign_film_no_vietnamese_signal"


def test_single_parenthesis_smiley_is_not_vietnamese():
    assert foreign_film_reason("jajaja =)") == "foreign_film_no_vietnamese_signal"
    assert foreign_language_reason("Que buena pelicula esta, la vi anoche con mis amigos =)") is not None

"""Luật hashtag_only / before_campaign (app/services/relevance/relevance_rules.py)."""

import pytest

from app.services.relevance.relevance_rules import before_campaign_reason, hashtag_only_reason, mention_check

MOVIE = {
    "id": "movie_memin",
    "slug": "me-min-giao-keo-voi-quy",
    "title": "Mẹ Mìn: Giao Kèo Với Quỷ",
    "released_at": "2026-11-27",
    "keywords": ["Mẹ Mìn", "#memin", "#phimmemin", "Minh Hằng Mẹ Mìn"],
}

POSTED = "2026-11-30T10:00:00"

# Bài ké hashtag: phải bị ẩn.
HIDE_CAPTIONS = [
    "Tóc Tiên hú hồn trước mối tình thanh mai trúc mã của Thạch Thảo #MeowEntertainment #Tiktokgiaitri #MeMin",
    "Dữ dữ #minhhang #nhatkimanh #rimathanhvy #showbiznhatbao #memin",
    "Vòng quanh sô-cô-la @e1k58 kawaii nhất ptcnn~~ @Minh Hằng #🍫 #memin #viral #fyp #chinese",
    "Công chúa của mẹ Min Phuong Min #phươngmin #memin",
    "#gatosgraciosos #doblajegatuno #cat #humorgatos #gatos #memin #acido #humor #pet",
]

# Phim không được nhắc ở đâu cả (kể cả hashtag): "no_mention".
NO_MENTION_CAPTIONS = [
    "Nghe bảo đoàn phim đã nuôi 300 người trong 10 ngày để cook ra mấy cảnh này:",
    "Chuẩn bị xách chân chạy cinetour 🏃 Có thể là lắc đầu t ra được thoại phim luôn",
    # "mẹ" + "#MinhHang" từng khớp từ khoá "Mẹ Mìn" vì ghép dính ("memin|hang"); giờ phải theo ranh giới từ (22/12/2026).
    "Mỡ nhờ được dòi nà mẹ 😆 #MinhHang #happynewyear2025",
]

# Có hashtag đặc trưng của phim (#phimMeMin, #meminmovie, #GiaoKeoVoiQuy): giữ dù phần chữ không nhắc phim.
FILM_HASHTAG_CAPTIONS = [
    "Tóc Tiên hú hồn trước mối tình thanh mai trúc mã của Thạch Thảo #MeowEntertainment #Tiktokgiaitri #MeMin #PhimMeMin",
    "Ai lại đi cướp một đứa con khỏi tay một người mẹ... #nhatkimanh #minhhang #meminmovie",
    "Dù là Quỳnh hay Zoe... #GiaoKeoVoiQuy #fyp",
]

# Bài thật: phải giữ.
KEEP_CAPTIONS = [
    "MẸ MÌN: GIAO KÈO VỚI Q.U.Ỷ - Đang chiếu tại rạp #ditheosao_ #phimMeMin",
    "💣 MẸ MÌ:N | ĐANG CHIẾU TẠI RẠP #MinhHang #phimMeMin",
    "Mẹ đóng phim kinh dị nhưng hậu trường của mẹ thì như phim hài ... #memin",
    "Phim còn nhìu chi tiết hay qá nè #MeMin #GiaoKeoVoiQuy",
    "Chị Hằng vô vai đẹp, slay, mượt mà không để lại vụn 🔥 #MinhHang #MeMin",
    "SỰ THẬT, MẸ MÌN LÀ AI? MẸ MÌN – GIAO KÈO VỚI QUỶ chính thức có lịch khởi chiếu",
]


@pytest.mark.parametrize("caption", HIDE_CAPTIONS)
def test_hashtag_only_hides(caption):
    assert hashtag_only_reason(caption, MOVIE, MOVIE["keywords"], POSTED) == "hashtag_only"


@pytest.mark.parametrize("caption", NO_MENTION_CAPTIONS)
def test_no_mention_hides_even_with_film_words(caption):
    assert hashtag_only_reason(caption, MOVIE, MOVIE["keywords"], POSTED) == "no_mention"


@pytest.mark.parametrize("caption", KEEP_CAPTIONS)
def test_hashtag_only_keeps(caption):
    assert hashtag_only_reason(caption, MOVIE, MOVIE["keywords"], POSTED) is None


# Từ điện ảnh trong hashtag / từ "vai" / tài khoản @ của phim / hashtag gõ sai: giữ.
KEEP_MORE_CAPTIONS = [
    "Cổ hài mà cổ vui quá tr luôn 😂#xuhuong #movie #cinetour #memin",
    "Quá hay😍 #linhthichxemfilm #memin #phimkinhdi #xuhuong#cinetour",
    "coi 1 mình ban đêm là sai lầm #memin #phimkinhdi #rapphim",
    "Khung hình này coi trên màn hình lớn mới thấy đã #memin #dienanhviet",
    "#reviewphim #memin #fyp",
    "Cái vai này cũng đáng chờ đợi nha #bizdaily #memin",
    "Dỗi ảnh lun #memin #cinestar #xuhuong",
    "👉 Con ước... Mẹ nhìn thấy con ở đây!? @meminmovie @minhhang2206 @casinhatkimanh @ysitranphuong",
    "ai coi rồi biết khúc này là khúc gì #memin #giaokevoiquy",
]

# Vẫn phải ẩn (hashtag_only): bài tiếng nước ngoài/không liên quan chỉ trùng hashtag.
STILL_HIDE_CAPTIONS = [
    "#HistorietasAntiguas #memin #Ibagué",
    "Botanas Memín!!! #botanasmemin",
    "Đóng đơn cùng em #nguyenlieusocheandam #andammemin",
    "Những thứ cần chuẩn bị trước khi sang Mỹ định cư. #đinhcu #xuhuong #MẹMin",
]


@pytest.mark.parametrize("caption", KEEP_MORE_CAPTIONS)
def test_film_words_in_hashtags_and_accounts_keep(caption):
    assert hashtag_only_reason(caption, MOVIE, MOVIE["keywords"], POSTED) is None


@pytest.mark.parametrize("caption", STILL_HIDE_CAPTIONS)
def test_unrelated_hashtag_posts_still_hidden(caption):
    assert hashtag_only_reason(caption, MOVIE, MOVIE["keywords"], POSTED) is not None


def test_cast_handle_keeps():
    movie = {**MOVIE, "cast": '["Minh Hằng", "Nhật Kim Anh"]'}

    assert mention_check("Xinh quá @minhhang2206 #memin", movie, movie["keywords"], POSTED) == (None, "cast")


@pytest.mark.parametrize("caption", FILM_HASHTAG_CAPTIONS)
def test_film_specific_hashtag_keeps(caption):
    assert hashtag_only_reason(caption, MOVIE, MOVIE["keywords"], POSTED) is None
    assert mention_check(caption, MOVIE, MOVIE["keywords"], POSTED) == (None, "film_hashtag")


def test_cast_name_keeps():
    movie = {**MOVIE, "cast": '["Minh Hằng", "Nhật Kim Anh"]', "director": "Lê Văn Phúc"}

    assert mention_check("Dữ dữ #minhhang #memin", movie, movie["keywords"], POSTED) == (None, "cast")
    assert mention_check("Khi hai người mẹ gặp nhau #NhatKimAnh #memin", movie, movie["keywords"], POSTED) == (
        None,
        "cast",
    )
    assert mention_check("Vòng quanh @Minh Hằng #memin", movie, movie["keywords"], POSTED) == (None, "cast")
    # Không có tên diễn viên nào: vẫn ẩn.
    assert hashtag_only_reason("Dữ dữ #xyz #memin", movie, movie["keywords"], POSTED) == "hashtag_only"


def test_author_affinity():
    cinetour = NO_MENTION_CAPTIONS[1]

    assert mention_check(cinetour, MOVIE, MOVIE["keywords"], POSTED, author_affinity=True) == (None, "affinity")
    assert mention_check(cinetour, MOVIE, MOVIE["keywords"], POSTED, author_affinity=False) == ("no_mention", None)
    assert mention_check("Dữ dữ #memin", MOVIE, MOVIE["keywords"], POSTED, author_affinity=True) == (None, "affinity")


def test_hashtag_keyword_does_not_count_as_plain_mention():
    # Từ khoá "#memin" chỉ là hashtag nên không cứu bài; từ khoá thường thì cứu.
    assert hashtag_only_reason("Dữ dữ #memin", MOVIE, ["#memin"], POSTED) == "hashtag_only"
    assert hashtag_only_reason("Minh Hằng Mẹ Mìn hôm nay", MOVIE, ["Minh Hằng Mẹ Mìn"], POSTED) is None


def test_before_campaign():
    assert before_campaign_reason("2024-05-01T00:00:00", MOVIE) == "before_campaign"
    assert before_campaign_reason("2021-03-01", MOVIE) == "before_campaign"
    assert before_campaign_reason("2026-08-20", MOVIE) is None
    assert before_campaign_reason(None, MOVIE) is None
    assert before_campaign_reason("2024-05-01", {"title": "X"}) is None


def test_casting_post_long_before_release_is_kept():
    """Bài casting đăng trước ngày chiếu hơn 1 năm nhưng có hashtag riêng của phim: không ẩn before_campaign."""
    from scripts.tools.recheck_hashtag_only import decide

    movie = {
        "title": "Hoàng Hậu Cuối Cùng",
        "slug": "hoang-hau-cuoi-cung",
        "released_at": "2027-03-05",
        "keywords": ["Hoàng Hậu Cuối Cùng", "#HoangHauCuoiCung"],
        "cast": None,
        "director": None,
    }
    casting = {
        "content": "Ứng viên Tuyết Mai. Vai ứng tuyển: Hoàng Hậu Nam Phương #HoangHauCuoiCung #GalaxyStudio",
        "posted_at": "2024-08-03T10:00:00Z",
    }
    junk = {
        "content": "Bánh ngon quá cả nhà ơi #banhngot",
        "posted_at": "2024-08-03T10:00:00Z",
    }

    assert decide(casting, movie)[0] is None
    assert decide(junk, movie)[0] == "before_campaign"

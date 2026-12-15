"""Số đếm bằng chữ/chữ số, phim thuộc loạt (phần tên dùng chung không đủ), tên diễn viên hai chữ cuối, khôi phục chọn lọc."""

from app.services.relevance.release_window import franchise_shared_names, part_phrases, short_title_names
from app.services.relevance.relevance_rules import cast_name_mentioned, mention_check, mentions_full_title
from app.services.relevance.text_rules import number_variants
from scripts.tools.recheck_hashtag_only import build_restore_plan, decide, restore_decision

# A. Số đếm: "Thứ Ba" = "thứ 3"
MAT = {"id": "m_mat", "title": "Con Mắt Thứ Ba", "released_at": "2026-12-03", "keywords": []}

# B. Phim phần 3: "Chị Chị Em Em" dùng chung với phần cũ
CCEE = {
    "id": "m_ccee",
    "title": "Chị Chị Em Em 3",
    "released_at": "2026-10-30",
    "cast": '["Nguyễn Cao Kỳ Duyên", "Steven Nguyễn"]',
    "keywords": ["#chichiemem", "Chị Chị Em Em 3"],
}

# C. "Thám Tử Kiên" dùng chung với phim trước (đang theo dõi)
KIEN = {
    "id": "m_kien",
    "title": "Thám Tử Kiên: Lời Nguyền Hoàng Kim",
    "released_at": "2027-02-06",
    "director": "Victor Vũ",
    "keywords": ["Thám Tử Kiên", "#thamtukien"],
}
KIEN_OTHERS = ["Thám Tử Kiên"]

MEMIN = {
    "id": "m_memin",
    "title": "Mẹ Mìn: Giao Kèo Với Quỷ",
    "released_at": "2026-11-27",
    "keywords": ["Mẹ Mìn", "#memin", "#phimmemin", "Minh Hằng Mẹ Mìn"],
}

SCOTTY = {"id": "m_scotty", "title": "Scotty: Giải Cứu Hoàng Thượng", "released_at": "2026-11-01", "keywords": []}


def check(content, movie, posted, others=()):
    return mention_check(content, movie, movie["keywords"], posted, other_titles=others)


def test_number_variants():
    assert number_variants("Con Mắt Thứ Ba") == ["con mắt thứ 3"]
    assert number_variants("Con Mắt Thứ 3") == ["con mắt thứ ba"]
    assert number_variants("Trên Con Đường Mới") == []


def test_number_word_plain_mention():
    content = "Sale data dọn thẻ nhớ ... Dương Story 56p:35🐠 ( premie con mắt thứ 3) Đình Khang ..."

    assert check(content, MAT, "2026-12-10") == (None, "plain_mention")


def test_number_word_hashtag():
    content = "“Trong tay anh, tay anh là tro tàn..” #ChangCoThienDuong #OSTConMatThu3"

    assert check(content, MAT, "2026-12-10") == (None, "film_hashtag")


def test_sequel_base_alone_is_not_enough():
    assert franchise_shared_names("Chị Chị Em Em 3") == {"chi chi em em"}
    content = "Hay mà sao nhiều ng bảo kh hay nhỉ 😃😃 #chichiemem #ninhduonglanngoc #kyduyen"

    assert check(content, CCEE, "2026-10-31") == ("no_mention", None)
    assert check("Cái tạo hình xuất sắc #CCEE  #Chichiemem  #ninhduonglanngoc", CCEE, "2026-09-25") == (
        "no_mention",
        None,
    )


def test_sequel_with_part_number_is_kept():
    assert check("Hay quá #chichiemem3 #kyduyen", CCEE, "2026-10-31") == (None, "film_hashtag")
    assert check("Đi xem chị chị em em 3 nè", CCEE, "2026-10-31") == (None, "plain_mention")
    assert check("Đi xem Chị Chị Em Em ba nè", CCEE, "2026-10-31") == (None, "plain_mention")


def test_old_part_posts_stay_hidden():
    old_one = {"content": "câu nói cứa lòng trong phim... #Thanhhang #chichiemem #drama", "posted_at": "2021-06-17"}
    old_two = {"content": "#tăng2 #chichiemem#karaoke ...", "posted_at": "2024-07-03"}

    for row in (old_one, old_two):
        reason, kept_by = decide(row, CCEE)

        assert reason == "before_campaign"
        assert kept_by is None


def test_cast_last_two_words():
    assert cast_name_mentioned("Đẹp quá #kyduyen", CCEE)
    assert cast_name_mentioned("Chị Kỳ Duyên diễn hay", CCEE)
    assert not cast_name_mentioned("Chị Duyên diễn hay", CCEE)


def test_franchise_shared_piece_is_hidden():
    content = "#kmv #riviu #thamtukienbyriviu khoảnh khắc Hai Mẫn Victor selfie cùng đoàn dễ thưn"

    assert short_title_names(KIEN["title"], KIEN_OTHERS) == ["loi nguyen hoang kim"]
    assert check(content, KIEN, "2026-11-28", KIEN_OTHERS) == ("no_mention", None)
    assert check("Thám tử Kiên hay quá #thamtukien", KIEN, "2026-11-28", KIEN_OTHERS) == ("no_mention", None)


def test_franchise_distinct_part_is_kept():
    assert check("Hay quá #loinguyenhoangkim", KIEN, "2026-11-28", KIEN_OTHERS) == (None, "film_hashtag")
    assert check("Hay quá #thamtukienloinguyenhoangkim", KIEN, "2026-11-28", KIEN_OTHERS) == (None, "film_hashtag")
    assert check("Thám Tử Kiên: Lời Nguyền Hoàng Kim chiếu Tết", KIEN, "2026-11-28", KIEN_OTHERS) == (
        None,
        "plain_mention",
    )


def test_franchise_prequel_post_is_before_campaign():
    row = {"content": "Toi mới xem thám tử kiên, nhịp phim ổn #thamtukien", "posted_at": "2025-12-18"}
    reason, kept_by = decide(row, KIEN, other_titles=KIEN_OTHERS)

    assert reason == "before_campaign"
    assert kept_by is None


def test_memin_regression():
    assert check("Dữ dữ #minhhang #memin", MEMIN, "2026-11-30") == ("hashtag_only", None)


def test_non_franchise_short_title_hashtag():
    assert check("Hay lắm #giaicuuhoangthuong", SCOTTY, "2026-11-05") == (None, "film_hashtag")
    assert check("Hay lắm #scotty", SCOTTY, "2026-11-05")[1] is None


def test_restore_decision():
    backup = {"post_id": "p1", "movie_id": "m_mat", "old_label": "related", "new_label": "uncertain"}
    good = {"content": "premie con mắt thứ 3", "posted_at": "2026-12-10", "relevance_label": "uncertain"}
    movie = {**MAT}

    assert restore_decision(backup, good, movie) == (True, "plain_mention")
    assert restore_decision(backup, None, movie) == (False, "missing")
    assert restore_decision(backup, {**good, "relevance_label": "related"}, movie) == (False, "changed")
    assert restore_decision(backup, {**good, "content": "bài khác"}, movie) == (False, "still_hidden")


CCEE_REAL = {
    "id": "m_ccee_real",
    "title": "Chị Chị Em Em 3",
    "released_at": "2026-10-30",
    "cast": '["Nguyễn Cao Kỳ Duyên", "Steven Nguyễn"]',
    "keywords": [
        "#CCEE3",
        "#ChiChiEmEm3",
        "#ccee",
        "#chichiemem",
        "#chichiemem3bysunsee",
        "Thị Mầu Chị Chị Em Em",
        "Chị Chị Em Em 3",
    ],
}


def test_acronym_and_numbered_keyword_hashtags_are_film_hashtags():
    assert check("#ccee3 hay", CCEE_REAL, "2026-10-20") == (None, "film_hashtag")
    assert check("hay #ChiChiEmEm3", CCEE_REAL, "2026-10-20") == (None, "film_hashtag")
    assert check("hay #chichiemem3bysunsee", CCEE_REAL, "2026-10-20") == (None, "film_hashtag")


def test_shared_acronym_and_keywords_do_not_count():
    assert check("Hay #ccee #kyduyen", CCEE_REAL, "2026-10-20") == ("no_mention", None)
    assert check("Hay #chichiemem #kyduyen", CCEE_REAL, "2026-10-20") == ("no_mention", None)
    assert check("Đi xem chị chị em em nha", CCEE_REAL, "2026-10-20") == ("no_mention", None)


def test_keyword_with_extra_distinctive_words_counts():
    assert check("Thị Mầu Chị Chị Em Em đỉnh", CCEE_REAL, "2026-10-20") == (None, "plain_mention")


def test_keyword_with_part_number_is_not_shared():
    movie = {**KIEN, "keywords": ["Thám Tử Kiên 2", "Thám Tử Kiên"]}

    assert check("Thám Tử Kiên 2 hay quá", movie, "2026-11-28", KIEN_OTHERS) == (None, "plain_mention")


def test_number_word_variant_needs_whole_phrase():
    # "chichiemem" + "bay..." viết liền chứa "chichiememba" nhưng không phải số ba.
    assert check("#chichiemem #bayngotngao", CCEE_REAL, "2026-10-20") == ("no_mention", None)
    assert check("chị chị em em bao nhiêu vậy", CCEE_REAL, "2026-10-20") == ("no_mention", None)


def test_known_franchise_titles_without_other_titles():
    content = "#thamtukienbyriviu thám tử kiên"

    assert franchise_shared_names(KIEN["title"], []) == {"tham tu kien"}
    assert check(content, KIEN, "2026-11-28", []) == ("no_mention", None)


def test_part_marker_false_positives():
    # Số hai chữ số và chữ "Vĩ" (không viết hoa kiểu số La Mã) không phải số phần.
    assert franchise_shared_names("Hẻm Cụt 22") == frozenset()
    assert franchise_shared_names("Hành Trình Kỳ Vĩ") == frozenset()
    assert franchise_shared_names("Hành Trình Kỳ VI") == {"hanh trinh ky"}
    assert franchise_shared_names("Quỷ Ăn Tạng Phần 4") == {"quy an tang"}
    # Số hai chữ số vẫn là số phần khi tên gốc là tên phim khác đang theo dõi.
    assert franchise_shared_names("Hẻm Cụt 22", ["Hẻm Cụt"]) == {"hem cut"}


def test_duplicate_rows_of_same_film_are_not_franchise():
    assert franchise_shared_names("Zootopia 2", ["Phi Vụ Động Trời 2 (Zootopia 2)"]) == {"zootopia"}
    assert franchise_shared_names("Phi Vụ Động Trời 2 (Zootopia 2)", ["Zootopia 2"]) == {"phi vu dong troi"}


def test_plain_part_phrases():
    movie = {"title": "QUỶ ĂN TẠNG 4: HỔ TINH (Tee Yod)", "released_at": "2026-10-24", "keywords": ["Quỷ Ăn Tạng"]}

    assert part_phrases(movie["title"])[0] == "quy an tang 4"
    assert check("Quỷ ăn tạng phần 4 sợ thật", movie, "2026-10-25")[1] == "plain_mention"
    assert check("xem quỷ ăn tạng 4", movie, "2026-10-25")[1] == "plain_mention"
    assert check("xem quỷ ăn tạng bốn nha", movie, "2026-10-25")[1] == "plain_mention"


def test_digit_variant_needs_word_boundary():
    movie = {"title": "Hai Phượng", "released_at": "2026-10-24", "keywords": []}

    assert check("Giá 12 phương án thôi", movie, "2026-10-25") == ("no_mention", None)
    assert not mentions_full_title("#chichiemem #bayngotngao", "Chị Chị Em Em 3")
    assert mentions_full_title("Đi xem chị chị em em ba", "Chị Chị Em Em 3")


def test_restore_plan_chain_and_safety():
    first = {"post_id": "p", "movie_id": "m", "old_label": "related", "old_labeled_at": "t0", "new_label": "uncertain"}
    again = {
        "post_id": "p",
        "movie_id": "m",
        "old_label": "uncertain",
        "old_labeled_at": "t1",
        "new_label": "not_related",
    }
    unrelated = {"post_id": "p", "movie_id": "m", "old_label": "related", "old_labeled_at": "t9", "new_label": "xx"}
    plan = build_restore_plan([first, again, unrelated])

    assert len(plan) == 1
    assert plan[0]["old_label"] == "related"
    assert plan[0]["old_labeled_at"] == "t0"
    assert plan[0]["expected_label"] == "not_related"

    # Dòng của file khôi phục (ẩn <- related) không được dùng để ẩn lại.
    reverse = {"post_id": "q", "movie_id": "m", "old_label": "uncertain", "old_labeled_at": "", "new_label": "related"}
    current = {"content": "premie con mắt thứ 3", "posted_at": "2026-12-10", "relevance_label": "related"}

    assert restore_decision(build_restore_plan([reverse])[0], current, {**MAT}) == (False, "not_restorable")


def test_restore_needs_keyword_match_for_null_label():
    backup = {"post_id": "p", "movie_id": "m", "old_label": "", "new_label": "uncertain"}
    current = {"content": "premie con mắt thứ 3", "posted_at": "2026-12-10", "relevance_label": "uncertain"}

    assert restore_decision(backup, current, {**MAT}) == (False, "not_visible")
    assert restore_decision(backup, {**current, "keyword_match": 1}, {**MAT}) == (True, "plain_mention")


def test_mention_check_speed_with_many_titles():
    # 400 phim khác: mỗi bài vẫn phải xử lý nhanh (kết quả phim thuộc loạt được nhớ, không tính lại cho từng bài).
    import time

    others = tuple(f"Phim Số {i} Của Tôi: Phần Phụ {i}" for i in range(400))
    content = "Hay quá #chichiemem3 #kyduyen chị chị em em 3 đáng xem"
    check(content, CCEE_REAL, "2026-10-20", others)
    started = time.perf_counter()

    for _ in range(200):
        check(content, CCEE_REAL, "2026-10-20", others)
    per_post_ms = (time.perf_counter() - started) / 200 * 1000

    assert per_post_ms < 5


QUY_AN_TANG = {"title": "QUỶ ĂN TẠNG 4: HỔ TINH (Tee Yod)", "released_at": "2026-10-09", "keywords": []}


def test_part_number_hashtags_without_keywords():
    post = "Quỷ ăn tạng p4 cũng kịch tính lắm, k khác gì Võ tòng đánh 🐅 #trending #quyantang4 #phimchieurap #xuhuong"

    assert check(post, QUY_AN_TANG, "2026-10-20") == (None, "plain_mention")
    assert check("Hay lắm #quyantang4 #trending", QUY_AN_TANG, "2026-10-20") == (None, "film_hashtag")
    assert check("#teeyod4 hay", QUY_AN_TANG, "2026-10-20") == (None, "film_hashtag")
    assert check("#quyantangphan4 hay", QUY_AN_TANG, "2026-10-20") == (None, "film_hashtag")
    assert check("#quyantang4byagency hay", QUY_AN_TANG, "2026-10-20") == (None, "film_hashtag")
    assert check("#quyantang hay", QUY_AN_TANG, "2026-10-20") == ("no_mention", None)
    assert check("#quyantang3 hay", QUY_AN_TANG, "2026-10-20") == ("no_mention", None)


def test_part_abbreviation_phrases():
    for text in ("quỷ ăn tạng p4 hay", "xem quỷ ăn tạng pt4", "quỷ ăn tạng p.4 sợ", "quỷ ăn tạng phần4 hay"):
        assert check(text, QUY_AN_TANG, "2026-10-20") == (None, "plain_mention"), text
    assert check("quỷ ăn tạng p3 hay", QUY_AN_TANG, "2026-10-20") == ("no_mention", None)


def test_base_hashtag_followed_by_part_number():
    assert check("#quyantang 4 hay lắm", QUY_AN_TANG, "2026-10-20") == (None, "film_hashtag")
    assert check("#quyantang phần 4", QUY_AN_TANG, "2026-10-20") == (None, "film_hashtag")
    assert check("#chichiemem 3 hay", CCEE_REAL, "2026-10-20") == (None, "film_hashtag")
    assert check("#chichiemem 2 hay", CCEE_REAL, "2026-10-20") == ("no_mention", None)

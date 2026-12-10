from app.services.relevance.trend_posts import caption_key, is_trend_post, parse_cast, repeated_captions, title_keys

TITLE = "Bò Sữa Bay"
CAST = ["Nguyễn Hùng", "Võ Điền Gia Huy"]


def post(content, author="someone"):
    return {"id": "p", "author": author, "content": content}


def trend(item, repeated=frozenset()):
    return is_trend_post(item, TITLE, CAST, set(repeated))


def test_short_caption_with_film_hashtag_only_is_not_trend():
    assert not trend(post("Ngày mẹ đồng ý  #bosuabay #xuhuongtiktok"))
    assert not trend(post("#bosuabay #fyp"))


def test_review_caption_is_not_trend():
    assert not trend(post("Phimm hayy thật sự luôn á #bosuabay"))
    assert not trend(post("Lớp mầm tập nhảy #VoDienGiaHuy #bsb #bosuabay #lothuongnhau"))
    assert not trend(post("#review #reviewphim #bosuabay"))


def test_film_title_in_caption_is_not_trend():
    assert not trend(post('"Bò Sữa Bay" dự kiến khởi chiếu 06.11.2026 #kenhquaysao'))
    assert not trend(post("Hài thật sự Bò Sữa Bay ơiiiii #phimdienanh"))


def test_film_page_is_never_trend():
    item = post("Tối nay gặp nhau nhé #bosuabay", author="Phim Bò Sữa Bay")
    assert not trend(item, {caption_key(item["content"])})


def test_caption_repeated_by_outsiders_is_trend():
    posts = [post("Ngày mẹ đồng ý 😂#nguyenhung#bosuabay", author=name) for name in ("a", "b", "c")]
    repeated = repeated_captions(posts, TITLE)
    assert repeated == {"ngay me dong y"}
    assert all(trend(item, repeated) for item in posts)


def test_repeated_caption_with_protected_tier_is_not_trend():
    for tier in ("owned", "pro", "media"):
        posts = [post("Ngày mẹ đồng ý #bosuabay", author=name) for name in ("a", "b", "c")]
        posts.append({**post("Ngày mẹ đồng ý", author="d"), "tier": tier})
        repeated = repeated_captions(posts, TITLE)
        assert repeated == set()
        assert not any(trend(item, repeated) for item in posts)


def test_repeated_caption_with_film_page_is_not_trend():
    posts = [post("Ngày mẹ đồng ý", author=name) for name in ("a", "b", "c", "Phim Bò Sữa Bay")]
    assert repeated_captions(posts, TITLE) == set()


def test_protected_tier_author_is_never_trend():
    for tier in ("owned", "pro", "media"):
        item = {**post("Xin lỗi vì đã giấu #bosuabay"), "tier": tier}
        assert not trend(item, {caption_key(item["content"])})
    assert trend({**post("Câu lặp"), "tier": "outsider"}, {"cau lap"})


def test_repeated_captions_counts_distinct_authors():
    posts = [post("Ngày mẹ đồng ý #a", author=name) for name in ("a", "b", "c")] + [post("Câu khác", author="a")] * 3
    assert repeated_captions(posts, TITLE) == {"ngay me dong y"}


def test_parse_cast_tolerates_bad_data():
    assert parse_cast('["A", 1]') == ["A"]
    assert parse_cast("not json") == []
    assert parse_cast(None) == []


def test_title_keys_cover_short_names():
    assert {"shaunthesheep", "quailaghenha"} <= set(title_keys("Shaun the Sheep: “Quái Lạ” Ghé Nhà"))
    assert {"quyantang4", "quyantang", "hotinh", "teeyod"} <= set(title_keys("QUỶ ĂN TẠNG 4: HỔ TINH (Tee Yod)"))
    assert {"chichiemem3", "chichiemem"} <= set(title_keys("Chị Chị Em Em 3"))
    assert "tham tu kien".replace(" ", "") in title_keys("Thám Tử Kiên: Lời Nguyền Hoàng Kim")


def test_short_title_in_caption_is_not_trend():
    title = "Shaun the Sheep: “Quái Lạ” Ghé Nhà"
    assert not is_trend_post(post("Shaun the Sheep is back this Halloween"), title, [], set())
    assert not is_trend_post(post("Bữa nay coi Shaun"), "Bữa Nay", [], set())

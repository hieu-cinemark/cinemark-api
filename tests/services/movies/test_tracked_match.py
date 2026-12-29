"""Ghép gợi ý với phim đang theo dõi (1-1, không ghép nhầm phần 2 / bản làm lại), điền chỗ trống, ghi chỗ lệch."""

import unicodedata

from app.services.movies import tracked_match as match


def suggestion(sid, title, day="2026-12-25", original=None, **extra):
    row = {"id": sid, "title": title, "original_title": original, "release_date": day}
    row.update(extra)
    return row


def movie(mid="m1", title="Mẹ Mìn", slug="me-min", released_at="2026-12-25", **extra):
    row = {"id": mid, "title": title, "slug": slug, "released_at": released_at}
    row.update(extra)
    return row


def matched_ids(suggestions, tracked):
    return {sid: m["id"] for sid, m in match.match_run(suggestions, tracked).items()}


def test_match_by_title_or_original_title_ignoring_case_spaces_and_unicode_form():
    s = [suggestion("s1", "Mẹ Mìn", original="Kidnapper")]
    assert matched_ids(s, [movie()]) == {"s1": "m1"}
    assert matched_ids(s, [movie(title="  MẸ   MÌN ")]) == {"s1": "m1"}
    assert matched_ids(s, [movie(title=unicodedata.normalize("NFD", "Mẹ Mìn"))]) == {"s1": "m1"}
    assert matched_ids(s, [movie(title="kidnapper")]) == {"s1": "m1"}


def test_no_accent_stripping_slug_or_fuzzy_matching():
    s = [suggestion("s1", "Mẹ Mìn")]
    assert matched_ids(s, [movie(title="Me Min")]) == {}
    assert matched_ids(s, [movie(title="Phim khác", slug="mẹ mìn")]) == {}
    assert matched_ids(s, [movie(title="Mẹ Mìn (Kidnapper)")]) == {}
    assert matched_ids(s, [movie(title="Mẹ Mìn 2")]) == {}


def test_date_is_only_a_tiebreak_never_a_rejection():
    s = [suggestion("s1", "Mẹ Mìn")]
    assert matched_ids(s, [movie(released_at="2019-06-01")]) == {"s1": "m1"}
    assert matched_ids(s, [movie(released_at=None)]) == {"s1": "m1"}
    assert matched_ids([suggestion("s1", "Mẹ Mìn", day=None)], [movie()]) == {"s1": "m1"}
    tracked = [movie("old", released_at="2019-06-01"), movie("new", released_at="2027-03-01")]
    assert matched_ids(s, tracked) == {"s1": "new"}
    tracked = [movie("none", released_at=None), movie("dated", released_at="2019-06-01")]
    assert matched_ids(s, tracked) == {"s1": "dated"}


def test_ties_without_a_nearer_date_are_skipped():
    s = [suggestion("s1", "Mẹ Mìn", day=None)]
    assert matched_ids(s, [movie("a"), movie("b")]) == {}


def test_one_movie_is_attached_to_at_most_one_suggestion_nearest_wins():
    far = suggestion("far", "Mẹ Mìn", day="2026-12-01")
    near = suggestion("near", "Mẹ Mìn", day="2026-12-24")
    assert matched_ids([far, near], [movie(released_at="2026-12-25")]) == {"near": "m1"}


def test_two_tmdb_entries_same_title_tied_distance_skip_both():
    a = suggestion("a", "Mẹ Mìn", day="2026-12-20")
    b = suggestion("b", "Mẹ Mìn", day="2026-12-30")
    assert matched_ids([a, b], [movie(released_at="2026-12-25")]) == {}


def test_two_movies_same_title_each_get_their_nearest_suggestion():
    s1 = suggestion("s1", "Mẹ Mìn", day="2026-12-01")
    s2 = suggestion("s2", "Mẹ Mìn", day="2027-01-30")
    tracked = [movie("m1", released_at="2026-12-02"), movie("m2", slug="me-min-b", released_at="2027-01-29")]
    assert matched_ids([s1, s2], tracked) == {"s1": "m1", "s2": "m2"}


def test_fill_only_empty_fields_never_overwrites():
    sug = suggestion(
        "s1",
        "Mẹ Mìn",
        age_rating="T18",
        origin="vn",
        genre="thriller",
        director="Đạo Diễn A",
        cast_json='["A", "B"]',
        poster_url="https://image.tmdb.org/t/p/w500/p.jpg",
        description="Mô tả",
    )
    current = movie(director="Người khác", description="", poster_url=None, age_rating="  ", genre="drama", cast="[]")
    fill = match.plan_fill(current, sug)
    assert "director" not in fill
    assert "genre" not in fill
    assert "released_at" not in fill
    assert fill["description"] == "Mô tả"
    assert fill["poster_url"].endswith("p.jpg")
    assert fill["age_rating"] == "T18"
    assert fill["origin"] == "vn"
    assert fill["cast"] == '["A", "B"]'
    assert "distributor" not in fill


def test_empty_cast_marker_counts_as_empty_but_real_cast_does_not():
    sug = suggestion("s1", "X", cast_json='["A"]')
    assert match.plan_fill(movie(cast="[]"), sug)["cast"] == '["A"]'
    assert match.plan_fill(movie(cast=" [] "), sug)["cast"] == '["A"]'
    assert "cast" not in match.plan_fill(movie(cast='["Đã có"]'), sug)
    assert match.plan_fill(movie(cast=None), suggestion("s1", "X", cast_json="[]")) == {}


def test_fill_skips_empty_suggestion_values():
    assert match.plan_fill(movie(released_at=None), {"release_date": None, "director": ""}) == {}


def test_conflicts_only_when_both_sides_have_different_values():
    sug = suggestion("s1", "X", age_rating="T18", origin="vn", genre="thriller")
    current = movie(released_at="2026-12-20", age_rating="T16", origin=None, genre="THRILLER")
    assert match.plan_conflicts(current, sug) == {
        "released_at": {"current": "2026-12-20", "suggested": "2026-12-25"},
        "age_rating": {"current": "T16", "suggested": "T18"},
    }
    assert match.plan_conflicts(movie(), sug) == {}


def test_match_by_movie_alias_and_bad_json_is_ignored():
    s = [suggestion("s1", "Tên TMDB", original="Kidnapper")]
    assert matched_ids(s, [movie(aliases='["Kidnapper"]')]) == {"s1": "m1"}
    assert matched_ids(s, [movie(aliases='["TÊN TMDB"]')]) == {"s1": "m1"}

    for bad in ("không phải json", '{"a": "Kidnapper"}', "[1, null]", None):
        assert matched_ids(s, [movie(aliases=bad)]) == {}

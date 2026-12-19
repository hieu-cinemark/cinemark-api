"""Chuyển dữ liệu TMDB thành trường gợi ý phim: độ tuổi, thể loại, nguồn gốc, ngày VN, đạo diễn / diễn viên, trailer."""

import json

from app.services.movies import suggestion_fields as fields

DISCOVER_ITEM = {
    "id": 1001,
    "title": "Mẹ Mìn",
    "original_title": "Kidnapper",
    "release_date": "2026-12-25",
    "poster_path": "/poster.jpg",
    "overview": "Một câu chuyện.",
    "genre_ids": [18, 53, 14],
}

DETAIL = {
    "id": 1001,
    "runtime": 105,
    "overview": "Mô tả chi tiết.",
    "poster_path": "/detail.jpg",
    "genres": [{"id": 18}, {"id": 27}],
    "origin_country": ["VN"],
    "production_countries": [{"iso_3166_1": "VN", "name": "Vietnam"}],
    "external_ids": {"imdb_id": "tt1234567"},
    "release_dates": {
        "results": [
            {"iso_3166_1": "US", "release_dates": [{"release_date": "2026-01-01T00:00:00.000Z", "type": 3}]},
            {
                "iso_3166_1": "VN",
                "release_dates": [
                    {"release_date": "2026-12-20T00:00:00.000Z", "type": 1, "certification": ""},
                    {"release_date": "2026-12-26T00:00:00.000Z", "type": 3, "certification": "C18"},
                    {"release_date": "2026-12-25T00:00:00.000Z", "type": 2, "certification": ""},
                ],
            },
        ]
    },
    "credits": {
        "cast": [{"name": f"Diễn viên {i}", "order": i} for i in range(12)][::-1],
        "crew": [
            {"name": "Biên kịch", "job": "Writer"},
            {"name": "Đạo Diễn A", "job": "Director"},
            {"name": "Đạo Diễn A", "job": "Director"},
        ],
    },
    "videos": {
        "results": [
            {"site": "YouTube", "type": "Teaser", "key": "teaser00000", "iso_639_1": "vi"},
            {"site": "YouTube", "type": "Trailer", "key": "enofficial0", "iso_639_1": "en", "official": True},
            {"site": "YouTube", "type": "Trailer", "key": "vietnamese0", "iso_639_1": "vi", "official": False},
            {"site": "Vimeo", "type": "Trailer", "key": "vimeo000000", "iso_639_1": "vi"},
        ]
    },
}


def test_title_key_folds_accents_and_d_and_slug():
    assert fields.title_key("Mẹ Mìn (Kidnapper)") == "memin"
    assert fields.title_key("me-min") == "memin"
    assert fields.title_key("ĐẤT TRỪNG PHƯƠNG NAM") == "dattrungphuongnam"
    assert fields.title_key(None) == ""


def test_normalize_age_maps_old_and_new_codes():
    assert fields.normalize_age("C18") == "T18"
    assert fields.normalize_age("c13") == "T13"
    assert fields.normalize_age("T-16") == "T16"
    assert fields.normalize_age("P") == "P"
    assert fields.normalize_age("K") == "K"
    assert fields.normalize_age("None") is None
    assert fields.normalize_age("") is None
    assert fields.normalize_age(None) is None


def test_genre_code_uses_priority_and_skips_unmapped():
    assert fields.genre_code([18, 53, 14]) == "thriller"
    assert fields.genre_code([18, 27]) == "horror"
    assert fields.genre_code([16, 27]) == "animation"
    assert fields.genre_code([14, 10402, 10770]) is None
    assert fields.genre_code([]) is None


def test_origin_of_countries():
    assert fields.origin_of(["VN"]) == "vn"
    assert fields.origin_of(["US", "VN"]) == "vn"
    assert fields.origin_of(["US"]) == "foreign"
    assert fields.origin_of([]) is None


def test_base_fields_from_calendar_item():
    base = fields.base_fields(DISCOVER_ITEM)
    assert base == {
        "title": "Mẹ Mìn",
        "original_title": "Kidnapper",
        "release_date": "2026-12-25",
        "poster_url": "https://image.tmdb.org/t/p/w500/poster.jpg",
        "description": "Một câu chuyện.",
        "genre": "thriller",
    }


def test_base_fields_drops_original_title_when_same_and_blank_overview():
    base = fields.base_fields({"id": 1, "title": "Avatar", "original_title": "Avatar", "overview": " "})
    assert base["original_title"] is None
    assert base["description"] is None
    assert base["release_date"] is None


def test_detail_fields_extracts_everything():
    detail = fields.detail_fields(DETAIL)
    assert detail["release_date"] == "2026-12-26"  # loại 3 (ra rạp) thắng loại 2 (giới hạn 12-25)
    assert detail["age_rating"] == "T18"
    assert detail["origin"] == "vn"
    assert detail["country"] == "Vietnam"
    assert detail["duration_min"] == 105
    assert detail["genre"] == "horror"
    assert detail["director"] == "Đạo Diễn A"
    assert json.loads(detail["cast_json"]) == [f"Diễn viên {i}" for i in range(8)]
    assert detail["trailer_url"] == "https://www.youtube.com/watch?v=vietnamese0"
    assert detail["imdb_id"] == "tt1234567"
    assert detail["poster_url"] == "https://image.tmdb.org/t/p/w500/detail.jpg"
    assert "distributor" not in detail


def test_detail_fields_empty_detail_gives_none():
    detail = fields.detail_fields({"id": 5})
    assert detail["release_date"] is None
    assert detail["origin"] is None
    assert detail["duration_min"] is None
    assert detail["cast_json"] is None
    assert detail["trailer_url"] is None


def test_vn_release_date_falls_back_to_limited_when_no_theatrical():
    detail = {
        "release_dates": {
            "results": [
                {
                    "iso_3166_1": "VN",
                    "release_dates": [
                        {"release_date": "2026-12-01T00:00:00.000Z", "type": 1},
                        {"release_date": "2026-12-25T00:00:00.000Z", "type": 2},
                    ],
                }
            ]
        }
    }
    assert fields.vn_release_date(detail) == "2026-12-25"
    assert fields.vn_release_date({"release_dates": {"results": []}}) is None


def test_title_key_keeps_part_markers_so_sequels_differ():
    original = fields.title_key("Kẻ Trộm Mặt Trăng")
    assert fields.title_key("Kẻ Trộm Mặt Trăng (Phần 2)") != original
    assert fields.title_key("Kẻ Trộm Mặt Trăng (Part 2)") != original
    assert fields.title_key("Kẻ Trộm Mặt Trăng (Season 3)") != original
    assert fields.title_key("Kẻ Trộm Mặt Trăng (Chapter One)") != original
    assert fields.title_key("Kẻ Trộm Mặt Trăng (2019)") != original
    assert fields.title_key("Kẻ Trộm Mặt Trăng 2") != original
    assert fields.title_key("Kẻ Trộm Mặt Trăng II") != original
    assert fields.title_key("Kẻ Trộm Mặt Trăng (Phần 2)") == fields.title_key("Kẻ trộm mặt trăng phần 2")
    # Ngoặc là tên gốc (không số, không chữ phần) thì vẫn bỏ.
    assert fields.title_key("Kẻ Trộm Mặt Trăng (Despicable Me)") == original

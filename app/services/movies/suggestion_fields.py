"""Biến dữ liệu TMDB (danh sách lịch chiếu + chi tiết một phim) thành các trường của bảng `movie_suggestions`.

Toàn hàm thuần (không gọi mạng, không đụng D1) nên test được bằng dữ liệu mẫu. Không đoán: thiếu dữ liệu thì để None.
"""

from __future__ import annotations

import json
import re
import unicodedata
from datetime import date
from typing import Any

from app.clients.connectors import tmdb

SOURCE = "tmdb"
VN_REGION = "VN"
MAX_CAST = 8
MAX_DIRECTORS = 2
POSTER_SIZE = "w500"

# Loại ngày phát hành của TMDB: 3 ra rạp (đại trà), 2 giới hạn. Loại 1 (công chiếu / suất sớm) không tính là ngày khởi chiếu.
THEATRICAL_TYPE = 3
LIMITED_TYPE = 2

# Thể loại TMDB -> mã thể loại của hệ thống. Thể loại không có trong bảng (Fantasy 14, Music 10402, TV Movie 10770) thì bỏ qua.
TMDB_GENRE_TO_CODE: dict[int, str] = {
    28: "action",  # Action
    12: "action",  # Adventure
    16: "animation",  # Animation
    35: "comedy",  # Comedy
    80: "thriller",  # Crime
    99: "documentary",  # Documentary
    18: "drama",  # Drama
    10751: "family",  # Family
    36: "drama",  # History
    27: "horror",  # Horror
    9648: "thriller",  # Mystery
    10749: "romance",  # Romance
    878: "scifi",  # Science Fiction
    53: "thriller",  # Thriller
    10752: "action",  # War
    37: "action",  # Western
}

# Phim có nhiều thể loại thì lấy mã đứng sớm nhất trong danh sách này (thể loại đặc trưng trước, chung chung sau).
GENRE_PRIORITY = (
    "animation",
    "horror",
    "documentary",
    "scifi",
    "thriller",
    "romance",
    "comedy",
    "action",
    "family",
    "drama",
)

# Phân loại độ tuổi tại Việt Nam: C13/C16/C18 (cũ) và T13/T16/T18 (mới) về một chuẩn.
AGE_RATINGS = {
    "P": "P",
    "K": "K",
    "T13": "T13",
    "C13": "T13",
    "T16": "T16",
    "C16": "T16",
    "T18": "T18",
    "C18": "T18",
}


def fold_text(text: str | None) -> str:
    """Chữ thường, bỏ dấu tiếng Việt (đ -> d), giữ nguyên các ký tự còn lại."""

    if not text:
        return ""
    replaced = str(text).replace("đ", "d").replace("Đ", "D")
    decomposed = unicodedata.normalize("NFKD", replaced)
    chars = []

    for char in decomposed:
        if not unicodedata.combining(char):
            chars.append(char)

    return "".join(chars).lower()


# Phần trong ngoặc nói lên PHẦN / bản của phim (có số hoặc các từ này) thì phải giữ, nếu không "X (Phần 2)" trùng "X".
_PART_WORDS = ("phan", "part", "season", "chapter")


def _keep_bracket(match: re.Match[str]) -> str:
    inner = fold_text(match.group(1))

    if re.search(r"\d", inner):
        return " " + match.group(1) + " "

    for word in _PART_WORDS:
        if word in inner:
            return " " + match.group(1) + " "

    return " "


def title_key(title: str | None) -> str:
    """Khoá so tên: bỏ dấu, chỉ giữ chữ và số. Bỏ phần trong ngoặc (vd. tên gốc "(Kidnapper)") TRỪ khi nó có số hoặc chữ
    phần / part / season / chapter. Số và số La Mã ở cuối được giữ, nên "X", "X 2", "X II", "X (Phần 2)" là các khoá khác nhau.
    Slug ("me-min") cho ra cùng khoá với tên ("Mẹ Mìn")."""

    without_brackets = re.sub(r"\(([^)]*)\)", _keep_bracket, str(title or ""))
    folded = fold_text(without_brackets)

    return re.sub(r"[^a-z0-9]+", "", folded)


def clean_text(value: Any) -> str | None:
    """Chuỗi đã cắt khoảng trắng hai đầu; rỗng thì None."""

    if value is None:
        return None
    text = str(value).strip()

    if not text:
        return None

    return text


def normalize_age(value: Any) -> str | None:
    """Độ tuổi về P | K | T13 | T16 | T18; không nhận ra thì None."""

    text = clean_text(value)

    if text is None:
        return None
    key = text.upper().replace("-", "").replace(" ", "")

    return AGE_RATINGS.get(key)


def parse_day(value: Any) -> str | None:
    """Ngày YYYY-MM-DD hợp lệ từ chuỗi ngày hoặc ngày-giờ ISO; sai thì None."""

    text = clean_text(value)

    if text is None:
        return None

    try:
        return date.fromisoformat(text[:10]).isoformat()
    except ValueError:
        return None


def genre_code(genre_ids: list[int]) -> str | None:
    """Một mã thể loại từ danh sách id thể loại TMDB; không có id nào ánh xạ được thì None."""

    codes = set()

    for genre_id in genre_ids:
        code = TMDB_GENRE_TO_CODE.get(genre_id)

        if code is not None:
            codes.add(code)

    for code in GENRE_PRIORITY:
        if code in codes:
            return code

    return None


def poster_url(path: Any) -> str | None:
    """Đường dẫn poster TMDB (`/abc.jpg`) thành URL đầy đủ."""

    text = clean_text(path)

    if text is None:
        return None

    return f"{tmdb.IMAGE_BASE}/{POSTER_SIZE}{text}"


def genre_ids_of(movie: dict[str, Any]) -> list[int]:
    """Danh sách id thể loại, từ `genre_ids` (kết quả danh sách) hoặc `genres` (chi tiết)."""

    ids: list[int] = []

    for genre_id in movie.get("genre_ids") or []:
        if isinstance(genre_id, int):
            ids.append(genre_id)

    for genre in movie.get("genres") or []:
        genre_id = genre.get("id")

        if isinstance(genre_id, int):
            ids.append(genre_id)

    return ids


def base_fields(item: dict[str, Any]) -> dict[str, Any]:
    """Trường lấy thẳng từ một dòng của lịch chiếu TMDB (không cần gọi chi tiết): tên, ngày chiếu VN, poster, mô tả, thể loại."""

    title = clean_text(item.get("title")) or clean_text(item.get("original_title")) or ""
    original = clean_text(item.get("original_title"))

    if original == title:
        original = None

    return {
        "title": title,
        "original_title": original,
        "release_date": parse_day(item.get("release_date")),
        "poster_url": poster_url(item.get("poster_path")),
        "description": clean_text(item.get("overview")),
        "genre": genre_code(genre_ids_of(item)),
    }


def vn_release_date(detail: dict[str, Any]) -> str | None:
    """Ngày khởi chiếu tại Việt Nam: ngày ra rạp (loại 3) sớm nhất; chỉ khi không có loại 3 mới lấy ngày giới hạn (loại 2)."""

    theatrical: list[str] = []
    limited: list[str] = []

    for entry in (detail.get("release_dates") or {}).get("results") or []:
        if entry.get("iso_3166_1") != VN_REGION:
            continue

        for item in entry.get("release_dates") or []:
            day = parse_day(item.get("release_date"))

            if day is None:
                continue

            if item.get("type") == THEATRICAL_TYPE:
                theatrical.append(day)
            elif item.get("type") == LIMITED_TYPE:
                limited.append(day)

    if theatrical:
        return min(theatrical)

    if limited:
        return min(limited)

    return None


def vn_age_rating(detail: dict[str, Any]) -> str | None:
    """Phân loại độ tuổi tại Việt Nam (certification) trong `release_dates` của chi tiết."""

    for entry in (detail.get("release_dates") or {}).get("results") or []:
        if entry.get("iso_3166_1") != VN_REGION:
            continue

        for item in entry.get("release_dates") or []:
            age = normalize_age(item.get("certification"))

            if age is not None:
                return age

    return None


def country_codes(detail: dict[str, Any]) -> list[str]:
    """Mã nước sản xuất: `origin_country` nếu có, không thì `production_countries`."""

    codes: list[str] = []

    for code in detail.get("origin_country") or []:
        codes.append(str(code))

    if codes:
        return codes

    for country in detail.get("production_countries") or []:
        code = country.get("iso_3166_1")

        if code:
            codes.append(str(code))

    return codes


def origin_of(codes: list[str]) -> str | None:
    """'vn' nếu có Việt Nam trong các nước, 'foreign' nếu có nước khác, None nếu không biết nước nào."""

    if not codes:
        return None

    if VN_REGION in codes:
        return "vn"

    return "foreign"


def country_names(detail: dict[str, Any]) -> str | None:
    """Tên các nước sản xuất (tiếng Anh theo TMDB) nối bằng dấu phẩy."""

    names: list[str] = []

    for country in detail.get("production_countries") or []:
        name = clean_text(country.get("name"))

        if name is not None:
            names.append(name)

    if not names:
        return None

    return ", ".join(names)


def directors(detail: dict[str, Any]) -> str | None:
    """Tên đạo diễn (tối đa MAX_DIRECTORS) nối bằng dấu phẩy."""

    names: list[str] = []

    for person in (detail.get("credits") or {}).get("crew") or []:
        if person.get("job") != "Director":
            continue
        name = clean_text(person.get("name"))

        if name is not None and name not in names:
            names.append(name)

        if len(names) >= MAX_DIRECTORS:
            break

    if not names:
        return None

    return ", ".join(names)


def cast_json(detail: dict[str, Any]) -> str | None:
    """Mảng JSON tên MAX_CAST diễn viên đứng đầu (đúng dạng cột `cast` của bảng movies)."""

    cast = (detail.get("credits") or {}).get("cast") or []
    ordered = sorted(cast, key=lambda person: person.get("order", 9999))
    names: list[str] = []

    for person in ordered:
        name = clean_text(person.get("name"))

        if name is not None and name not in names:
            names.append(name)

        if len(names) >= MAX_CAST:
            break

    if not names:
        return None

    return json.dumps(names, ensure_ascii=False)


def trailer_url(detail: dict[str, Any]) -> str | None:
    """Link YouTube của trailer: ưu tiên bản tiếng Việt, rồi bản chính thức."""

    best_key = None
    best_score = -1

    for video in (detail.get("videos") or {}).get("results") or []:
        if video.get("site") != "YouTube" or video.get("type") != "Trailer" or not video.get("key"):
            continue
        score = 0

        if video.get("iso_639_1") == "vi":
            score += 2

        if video.get("official"):
            score += 1

        if score > best_score:
            best_score = score
            best_key = video["key"]

    if best_key is None:
        return None

    return f"https://www.youtube.com/watch?v={best_key}"


def imdb_id_of(detail: dict[str, Any]) -> str | None:
    """Mã IMDb (tt...) trong `external_ids`."""

    value = clean_text((detail.get("external_ids") or {}).get("imdb_id"))

    if value is not None and re.match(r"^tt\d+$", value):
        return value

    return None


def detail_fields(detail: dict[str, Any]) -> dict[str, Any]:
    """Trường lấy từ chi tiết một phim TMDB (gọi `tmdb.movie_brief`). Trường nào TMDB không có thì None.

    Không có nhà phát hành: TMDB không có nhà phát hành tại Việt Nam, để trống chứ không đoán.
    """

    codes = country_codes(detail)
    runtime = detail.get("runtime")
    duration = runtime if isinstance(runtime, int) and runtime > 0 else None
    fields: dict[str, Any] = {
        "release_date": vn_release_date(detail),
        "age_rating": vn_age_rating(detail),
        "origin": origin_of(codes),
        "country": country_names(detail),
        "duration_min": duration,
        "genre": genre_code(genre_ids_of(detail)),
        "director": directors(detail),
        "cast_json": cast_json(detail),
        "description": clean_text(detail.get("overview")),
        "poster_url": poster_url(detail.get("poster_path")),
        "trailer_url": trailer_url(detail),
        "imdb_id": imdb_id_of(detail),
    }

    return fields

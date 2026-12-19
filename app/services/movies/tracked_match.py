"""Ghép gợi ý phim với phim đang theo dõi (bảng movies), tự điền trường còn trống và ghi chỗ lệch.

Toàn hàm thuần. Quy tắc cứng: KHÔNG BAO GIỜ ghi đè giá trị có sẵn của phim; chỗ khác nhau chỉ được ghi vào `conflicts`.
Thà không ghép còn hơn ghép nhầm: phần 2 / bản làm lại / phim trùng tên không được dính vào phim gốc.
"""

from __future__ import annotations

from datetime import date
from typing import Any

from app.core.logging import get_logger
from app.services.movies.suggestion_fields import clean_text, title_key

logger = get_logger(__name__)

MATCH_DAYS = 45

# Khoảng cách xếp sau mọi cặp có ngày: dùng cho cặp thiếu ngày (chỉ ghép được khi tên Việt trùng và duy nhất).
UNDATED_DISTANCE = MATCH_DAYS + 1

# (cột của movies, cột của movie_suggestions) được tự điền khi phim còn trống. Không có nhà phát hành: TMDB không có.
FILL_FIELDS: tuple[tuple[str, str], ...] = (
    ("released_at", "release_date"),
    ("age_rating", "age_rating"),
    ("origin", "origin"),
    ("genre", "genre"),
    ("director", "director"),
    ("cast", "cast_json"),
    ("poster_url", "poster_url"),
    ("description", "description"),
)

# Trường có giá trị ngắn, so sánh được: có giá trị cả hai bên mà khác nhau thì ghi vào conflicts.
CONFLICT_FIELDS: tuple[tuple[str, str], ...] = (
    ("released_at", "release_date"),
    ("age_rating", "age_rating"),
    ("origin", "origin"),
    ("genre", "genre"),
)

# Cinemark lưu danh sách diễn viên rỗng là "[]" (không phải NULL).
EMPTY_MARKERS = ("[]",)


def is_empty(value: Any) -> bool:
    """Giá trị coi như trống: None, chuỗi toàn khoảng trắng, hoặc "[]" (danh sách rỗng)."""

    text = clean_text(value)

    if text is None:
        return True

    return text in EMPTY_MARKERS


def _day(value: Any) -> date | None:
    text = clean_text(value)

    if text is None:
        return None

    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def _suggestion_keys(suggestion: dict[str, Any]) -> set[str]:
    keys: set[str] = set()

    for name in (suggestion.get("title"), suggestion.get("original_title")):
        key = title_key(name)

        if key:
            keys.add(key)

    return keys


def _movie_keys(movie: dict[str, Any]) -> set[str]:
    keys: set[str] = set()

    for name in (movie.get("title"), movie.get("slug")):
        key = title_key(name)

        if key:
            keys.add(key)

    return keys


def match_run(suggestions: list[dict[str, Any]], tracked: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Ghép một lượt: {id gợi ý: phim đang theo dõi}, mỗi phim và mỗi gợi ý nằm trong tối đa MỘT cặp.

    Một cặp là ứng viên khi tên khớp (không dấu, so cả tên lẫn slug; gợi ý so cả tên Việt lẫn tên gốc) VÀ:
    - cả hai có ngày: lệch tối đa MATCH_DAYS ngày;
    - một bên thiếu ngày: tên Việt của gợi ý trùng khít tên / slug phim, và trong lượt này chỉ có đúng một gợi ý và đúng một
      phim mang khoá tên đó.
    Cặp được nhận khi hai bên là lựa chọn gần nhất của nhau và không hoà; hoà hoặc tranh chấp thì bỏ cả hai và log.

    Args:
        suggestions: Các dòng gợi ý của lượt (có id, title, original_title, release_date).
        tracked: Các phim đang theo dõi (dòng của bảng movies).
    """

    suggestion_title_count: dict[str, int] = {}

    for suggestion in suggestions:
        key = title_key(suggestion.get("title"))

        if key:
            suggestion_title_count[key] = suggestion_title_count.get(key, 0) + 1
    movie_key_count: dict[str, int] = {}

    for movie in tracked:
        for key in _movie_keys(movie):
            movie_key_count[key] = movie_key_count.get(key, 0) + 1
    # candidates: danh sách (khoảng cách, id gợi ý, id phim)
    candidates: list[tuple[int, str, str]] = []

    for suggestion in suggestions:
        suggestion_keys = _suggestion_keys(suggestion)
        suggestion_day = _day(suggestion.get("release_date"))
        vietnamese_key = title_key(suggestion.get("title"))

        for movie in tracked:
            shared = suggestion_keys & _movie_keys(movie)

            if not shared:
                continue
            movie_day = _day(movie.get("released_at"))

            if suggestion_day is not None and movie_day is not None:
                distance = abs((movie_day - suggestion_day).days)

                if distance > MATCH_DAYS:
                    continue
                candidates.append((distance, suggestion["id"], movie["id"]))

                continue

            # Thiếu ngày một bên: chỉ nhận khi tên Việt trùng khít và duy nhất cả hai phía.
            if vietnamese_key not in shared:
                continue

            if suggestion_title_count.get(vietnamese_key, 0) != 1 or movie_key_count.get(vietnamese_key, 0) != 1:
                continue
            candidates.append((UNDATED_DISTANCE, suggestion["id"], movie["id"]))

    best_for_suggestion = _best_partner(candidates, by_suggestion=True)
    best_for_movie = _best_partner(candidates, by_suggestion=False)
    movies_by_id = {movie["id"]: movie for movie in tracked}
    matches: dict[str, dict[str, Any]] = {}

    for _distance, suggestion_id, movie_id in candidates:
        wanted_movie = best_for_suggestion.get(suggestion_id)
        wanted_suggestion = best_for_movie.get(movie_id)

        if wanted_movie == movie_id and wanted_suggestion == suggestion_id:
            matches[suggestion_id] = movies_by_id[movie_id]

    for suggestion_id in {item[1] for item in candidates}:
        if suggestion_id not in matches:
            logger.info("movie_suggestions_match_skipped", suggestion_id=suggestion_id)

    return matches


def _best_partner(candidates: list[tuple[int, str, str]], *, by_suggestion: bool) -> dict[str, str | None]:
    """Với mỗi gợi ý (hoặc mỗi phim): id đối tác gần nhất; None nếu hai đối tác hoà khoảng cách."""

    best: dict[str, tuple[int, str | None]] = {}

    for distance, suggestion_id, movie_id in candidates:
        owner = suggestion_id if by_suggestion else movie_id
        partner = movie_id if by_suggestion else suggestion_id
        current = best.get(owner)

        if current is None or distance < current[0]:
            best[owner] = (distance, partner)
        elif distance == current[0] and current[1] != partner:
            best[owner] = (distance, None)

    return {owner: value[1] for owner, value in best.items()}


def plan_fill(movie: dict[str, Any], suggestion: dict[str, Any]) -> dict[str, Any]:
    """Các cột của movies cần điền: chỉ cột đang trống (None, toàn khoảng trắng, hoặc "[]") mà gợi ý có giá trị.

    Args:
        movie: Dòng bảng movies.
        suggestion: Dòng gợi ý.
    """

    fill: dict[str, Any] = {}

    for movie_column, suggestion_column in FILL_FIELDS:
        if not is_empty(movie.get(movie_column)):
            continue
        value = clean_text(suggestion.get(suggestion_column))

        if value is not None and not is_empty(value):
            fill[movie_column] = value

    return fill


def plan_conflicts(movie: dict[str, Any], suggestion: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Chỗ phim đang có giá trị khác gợi ý: {trường: {current, suggested}}. Trường trống (sẽ được điền) không tính.

    Args:
        movie: Dòng bảng movies (trước khi điền).
        suggestion: Dòng gợi ý.
    """

    conflicts: dict[str, dict[str, Any]] = {}

    for movie_column, suggestion_column in CONFLICT_FIELDS:
        current = clean_text(movie.get(movie_column))
        suggested = clean_text(suggestion.get(suggestion_column))

        if current is None or suggested is None:
            continue

        if movie_column == "released_at":
            if current[:10] == suggested[:10]:
                continue
        elif current.casefold() == suggested.casefold():
            continue
        conflicts[movie_column] = {"current": current, "suggested": suggested}

    return conflicts

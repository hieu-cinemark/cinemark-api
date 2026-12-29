"""Ghép gợi ý phim với phim đang theo dõi (bảng movies), tự điền trường còn trống và ghi chỗ lệch.

Toàn hàm thuần. Quy tắc cứng: KHÔNG BAO GIỜ ghi đè giá trị có sẵn của phim; chỗ khác nhau chỉ được ghi vào `conflicts`.
Ghép theo tên: một tên bất kỳ của phim (tên chính, tên khác) trùng tên Việt hoặc tên gốc của gợi ý, không phân biệt hoa thường.
"""

from __future__ import annotations

from datetime import date
from typing import Any

from app.core.logging import get_logger
from app.domain.movie_aliases import movie_name_key, parse_aliases
from app.services.movies.suggestion_fields import clean_text

logger = get_logger(__name__)

# Khoảng cách của cặp thiếu ngày: lớn hơn mọi độ lệch ngày thật, nên xếp sau mọi cặp có ngày.
UNDATED_DISTANCE = date.max.toordinal()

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
        key = movie_name_key(name)

        if key:
            keys.add(key)

    return keys


def _movie_keys(movie: dict[str, Any]) -> set[str]:
    keys: set[str] = set()

    for name in (movie.get("title"), *parse_aliases(movie.get("aliases"))):
        key = movie_name_key(name)

        if key:
            keys.add(key)

    return keys


def match_run(suggestions: list[dict[str, Any]], tracked: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Ghép một lượt: {id gợi ý: phim đang theo dõi}, mỗi phim và mỗi gợi ý nằm trong tối đa MỘT cặp.

    Một cặp là ứng viên khi một tên của phim (tên chính hoặc tên khác) trùng tên Việt hoặc tên gốc của gợi ý (xem
    `movie_name_key`). Nhiều ứng viên thì lấy cặp có ngày chiếu gần nhau nhất; cặp thiếu ngày xếp sau cặp có ngày.
    Cặp được nhận khi hai bên là lựa chọn gần nhất của nhau và không hoà; hoà hoặc tranh chấp thì bỏ cả hai và log.

    Args:
        suggestions: Các dòng gợi ý của lượt (có id, title, original_title, release_date).
        tracked: Các phim đang theo dõi (dòng của bảng movies).
    """

    # candidates: danh sách (khoảng cách, id gợi ý, id phim)
    candidates: list[tuple[int, str, str]] = []

    for suggestion in suggestions:
        suggestion_keys = _suggestion_keys(suggestion)
        suggestion_day = _day(suggestion.get("release_date"))

        for movie in tracked:
            if not suggestion_keys & _movie_keys(movie):
                continue
            movie_day = _day(movie.get("released_at"))
            distance = UNDATED_DISTANCE

            if suggestion_day is not None and movie_day is not None:
                distance = abs((movie_day - suggestion_day).days)
            candidates.append((distance, suggestion["id"], movie["id"]))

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

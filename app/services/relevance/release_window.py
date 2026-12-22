"""Cửa sổ thời gian quanh ngày chiếu và các tên rút gọn của phim hợp lệ trong cửa sổ đó."""

from __future__ import annotations

import re
from collections.abc import Iterable
from datetime import timedelta
from functools import lru_cache

from app.core.logging import get_logger
from app.core.time import parse_day
from app.services.relevance.film_phrases import STRONG_FILM_PHRASES
from app.services.relevance.text_rules import contains_phrase, normalize_title, squash

logger = get_logger(__name__)

# Quy tắc "quanh ngày công chiếu" (release_window, 17/10/2026)
# Bài nhắc TÊN LOẠT PHIM (tên bỏ số phần / phần trước ":" / tên trong ngoặc: "Út Lan", "Shaun the Sheep", "Tee Yod", "Lên
# Hương") kèm từ ngữ rạp chiếu, đăng trong khoảng quanh ngày công chiếu, là về phim đang chiếu - kể cả khi tên là cụm từ
# thường ngày hay trùng tên phần trước. Bài phần cũ trong danh sách hashtag phần lớn là video đăng từ năm trước nên ngày đăng
# tách được chúng. Đo trên bài ẩn chỉ dùng ngày đăng thì nâng 1.695 bài lẫn nhiều rác; ngày + tên loạt + từ rạp
# còn khoảng 190 bài, phần lớn đúng ("SHAUN THE SHEEP hôm nay ra mắt... suất sớm", "#lenhuong đi coi về").
RELEASE_WINDOW_BEFORE_DAYS = 7

RELEASE_WINDOW_AFTER_DAYS = 60

_RELEASE_CONTEXT_PHRASES = (
    *STRONG_FILM_PHRASES,
    "cinetour",
    "tham do",
    "di xem",
    "di coi",
    "xem phim",
    "coi phim",
    "phim hay",
    "dang chieu",
    "ra mat",
    "suat som",
    "showcase",
    "review phim",
    "gala",
)


def franchise_names(title: str | None) -> list[str]:
    """Tên loạt phim từ tên phim (đã bỏ dấu, bỏ số phần): cả tên, phần trước ":" / "(", và tên trong ngoặc - mỗi tên từ
    hai chữ và năm ký tự viết liền trở lên.

    Args:
        title: Tiêu đề của mục đang xử lý.
    """
    raw = str(title or "")
    names: list[str] = []

    for part in [raw, re.split(r"[:(（]", raw, maxsplit=1)[0], *re.findall(r"[(（]([^)）]+)[)）]", raw)]:
        words = [word for word in normalize_title(part).split() if not word.isdigit()]
        name = " ".join(words)

        if len(words) >= 2 and len(squash(name)) >= 5 and name not in names:
            names.append(name)

    return names


def in_release_window(content: str | None, movie: dict | None, posted_at: object) -> bool:
    """Xem phần chú thích RELEASE_WINDOW_*: đăng trong [công chiếu - BEFORE, công chiếu + AFTER] ngày, nhắc tên loạt phim
    và có từ ngữ rạp chiếu."""
    movie = movie or {}
    released, posted = parse_day(movie.get("released_at")), parse_day(posted_at)

    if not released or not posted:
        return False

    if (
        not released - timedelta(days=RELEASE_WINDOW_BEFORE_DAYS)
        <= posted
        <= released + timedelta(days=RELEASE_WINDOW_AFTER_DAYS)
    ):
        return False
    text = normalize_title(content)

    if not text:
        return False
    squashed = squash(text)

    if not any(contains_phrase(text, name) or squash(name) in squashed for name in franchise_names(movie.get("title"))):
        return False

    return any(contains_phrase(text, phrase) for phrase in _RELEASE_CONTEXT_PHRASES)


# Tên rút gọn quanh ngày công chiếu (short_title, 21/10/2026)
# Bài booking / page chung hay chỉ viết tên ngắn: "Phim Scotty đang chiếu", "#scotty" cho "SCOTTY: GIẢI CỨU HOÀNG THƯỢNG" -
# cổng mentions_keyword_or_title cần đủ tên nên loại (đo 21/10: 4 bài booking Scotty của Fan Xi Nê Ma bị loại như vậy).
# Nhận tên rút gọn (phần trước / sau ":" hoặc " - ", tên trong ngoặc) khi bài đăng trong khoảng quanh ngày công chiếu -
# quảng bá thường bắt đầu cả tháng trước ngày chiếu nên cửa sổ trước rộng hơn RELEASE_WINDOW_BEFORE_DAYS.
SHORT_TITLE_BEFORE_DAYS = 30

SHORT_TITLE_AFTER_DAYS = 60

# Tên một chữ phải dài từ chừng này ký tự ("scotty") - chữ ngắn ("mai", "nha") là từ thường ngày.
SHORT_TITLE_MIN_SINGLE_WORD = 6


# Phim thuộc loạt (franchise, 15/12/2026)
# Phần tên dùng chung với phim khác trong loạt ("Thám Tử Kiên" của "Thám Tử Kiên: Lời Nguyền Hoàng Kim", "Chị Chị Em Em" của
# "Chị Chị Em Em 3") không chứng tỏ bài nói về phim NÀY: bài phải mang phần phân biệt ("lời nguyền hoàng kim", số phần "3"). Cửa
# sổ trước ngày chiếu của phần phân biệt rộng hơn tên rút gọn thường vì quảng bá phim phần mới bắt đầu sớm.
FRANCHISE_DISTINCT_BEFORE_DAYS = 90

# Phần trước của các loạt phim KHÔNG có trong bảng movies (không theo dõi) nên không tự phát hiện được tên dùng chung từ
# danh sách phim. Thêm tên phim phần trước vào đây khi theo dõi một phần mới của loạt đó.
KNOWN_FRANCHISE_TITLES = (
    "Thám Tử Kiên: Kỳ Án Không Đầu",
    "Shaun the Sheep",
)

_ROMAN_PARTS = ("ii", "iii", "iv", "v", "vi", "vii", "viii", "ix", "x")

# Số La Mã chỉ tính là số phần khi tên gốc viết HOA đúng như vậy ("QUỶ ĂN TẠNG IV"); "Kỳ Vĩ" (vĩ -> "vi") không phải số phần.
_ROMAN_UPPER = tuple(roman.upper() for roman in _ROMAN_PARTS)

_ROMAN_VALUES = {"ii": "2", "iii": "3", "iv": "4", "v": "5", "vi": "6", "vii": "7", "viii": "8", "ix": "9", "x": "10"}

# Số 1-10 bằng chữ đã bỏ dấu, đứng sau "phần" / "part" (giá trị là chữ số).
_FOLDED_NUMBER_WORDS = {
    "mot": "1",
    "hai": "2",
    "ba": "3",
    "bon": "4",
    "nam": "5",
    "sau": "6",
    "bay": "7",
    "tam": "8",
    "chin": "9",
    "muoi": "10",
}

_PART_WORDS = ("phan", "part")

_TITLE_SPLIT_RE = re.compile(r"\s*[:：]\s*|\s+[-–]\s+")

_HEAD_SPLIT_RE = re.compile(r"[:：(（]|\s+[-–]\s+")


def _is_part_number(word: str) -> bool:
    """Từ là số sau "phần"/"part": một-hai chữ số (không tính năm), số La Mã II-X hoặc số 1-10 bằng chữ.

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """

    if word.isdigit():
        return len(word) <= 2

    return word in _ROMAN_VALUES or word in _FOLDED_NUMBER_WORDS


def part_value(word: str) -> str | None:
    """Giá trị chữ số của một từ chỉ số phần (đã bỏ dấu/chữ thường): "4", "bon", "iv" -> "4"; không phải số thì None."""

    if word.isdigit():
        return str(int(word))

    return _FOLDED_NUMBER_WORDS.get(word) or _ROMAN_VALUES.get(word)


def part_marker(raw_head: str, known: Iterable[str] = ()) -> tuple[list[str], list[str]] | None:
    """(các từ tên gốc, các từ dấu hiệu phần) của phần đầu tên phim, hoặc None khi không có dấu hiệu phần. Dấu hiệu phần là:
      - "phần N" / "part N" ở cuối (N là số, số La Mã hoặc số bằng chữ);
      - MỘT chữ số từ 2 đến 9 ở cuối ("Chị Chị Em Em 3"); số khác ("Hẻm Cụt 22") chỉ tính khi tên gốc nằm trong `known` (tên
        hoặc phần tên của phim khác / loạt phim đã biết);
      - số La Mã II-X ở cuối, chỉ khi tên gốc viết HOA đúng như vậy (không dấu): "Kỳ Vĩ" không phải "Kỳ VI".
    Bỏ dấu hiệu xong tên gốc phải còn ít nhất một từ."""
    words = normalize_title(raw_head).split()
    raw_tokens = [token.strip(".,;:!?()[]\"'“”‘’") for token in raw_head.split()]
    known_set = set(known)

    if len(words) >= 3 and words[-2] in _PART_WORDS and _is_part_number(words[-1]):
        return words[:-2], words[-2:]

    if len(words) < 2:
        return None
    last = words[-1]

    if last.isdigit():
        if len(last) == 1 and 2 <= int(last) <= 9:
            return words[:-1], [last]

        if len(last) <= 2 and " ".join(words[:-1]) in known_set:
            return words[:-1], [last]

        return None

    if last in _ROMAN_PARTS and raw_tokens and raw_tokens[-1] == last.upper():
        return words[:-1], [last]

    return None


def _title_pieces(title: str | None) -> list[str]:
    """Các phần của tên phim (đã bỏ dấu): từng phần tách bởi ":" / " - " (bỏ phần trong ngoặc) và tên trong ngoặc.

    Args:
        title: Tiêu đề của mục đang xử lý.
    """
    raw = str(title or "")
    pieces = [*_TITLE_SPLIT_RE.split(raw), *re.findall(r"[(（]([^)）]+)[)）]", raw)]
    names: list[str] = []

    for piece in pieces:
        name = normalize_title(re.sub(r"[(（][^)）]*[)）]", "", piece))

        if name and name not in names:
            names.append(name)

    return names


def _trailing_part_marker(raw: str) -> tuple[str, str] | None:
    """(tên gốc, giá trị số phần) khi tên phim có dạng "TÊN: ... - PHẦN BA": phần đầu không có dấu hiệu phần nhưng phần CUỐI
    của tên (tách bởi ":" / " - ") chỉ gồm đúng "phần N" / "part N". Tên gốc là phần đầu ("DUNE"). Không có thì None.

    Args:
        raw: Tên phim thô.
    """
    pieces = [piece for piece in _TITLE_SPLIT_RE.split(raw) if piece.strip()]

    if len(pieces) < 2:
        return None
    last_words = normalize_title(re.sub(r"[(（][^)）]*[)）]", "", pieces[-1])).split()

    if len(last_words) != 2 or last_words[0] not in _PART_WORDS or not _is_part_number(last_words[1]):
        return None
    head = _HEAD_SPLIT_RE.split(raw, maxsplit=1)[0]
    base = normalize_title(head)
    value = part_value(last_words[1])

    if not base or not value:
        return None

    return base, value


@lru_cache(maxsize=4096)
def _title_info(raw: str) -> tuple[str, tuple[str, ...], str | None, str | None]:
    """(tên đã bỏ dấu, các phần tên, tên gốc nếu có dấu hiệu phần, giá trị số phần) của một tên phim - tính một lần cho mỗi tên.

    Args:
        raw: Giá trị thô từ nguồn dữ liệu.
    """
    head = _HEAD_SPLIT_RE.split(raw, maxsplit=1)[0]
    marker = part_marker(head)

    if marker is None:
        trailing = _trailing_part_marker(raw)

        if trailing is None:
            return normalize_title(raw), tuple(_title_pieces(raw)), None, None

        return normalize_title(raw), tuple(_title_pieces(raw)), trailing[0], trailing[1]

    return normalize_title(raw), tuple(_title_pieces(raw)), " ".join(marker[0]), part_value(marker[1][-1])


def part_base(title: str | None) -> str | None:
    """Tên gốc (đã bỏ dấu) của phim có dấu hiệu phần, hoặc None - xem part_phrases.

    Args:
        title: Tiêu đề của mục đang xử lý.
    """

    return _title_info(str(title or ""))[2]


@lru_cache(maxsize=2048)
def _franchise_shared_cached(raw: str, other_titles: tuple[str, ...]) -> frozenset[str]:
    own_full, pieces, _, _ = _title_info(raw)
    head = _HEAD_SPLIT_RE.split(raw, maxsplit=1)[0]
    infos = []

    for other in (*other_titles, *KNOWN_FRANCHISE_TITLES):
        info = _title_info(str(other or ""))

        if info[0] and info[0] != own_full:
            infos.append(info)
    known: set[str] = set()

    for full, other_pieces, base, _ in infos:
        known.add(full)
        known.update(other_pieces)

        if base:
            known.add(base)
    shared: set[str] = set()
    marker = part_marker(head, known)
    own_part = part_value(marker[1][-1]) if marker else None

    if marker:
        shared.add(" ".join(marker[0]))
    elif _title_info(raw)[2]:
        # Số phần nằm cuối tên ("DUNE: HÀNH TINH CÁT - PHẦN BA"): tên gốc "dune" cũng dùng chung với phần trước.
        shared.add(str(_title_info(raw)[2]))
        own_part = _title_info(raw)[3]

    if len(pieces) < 2:
        return frozenset(shared)
    others: set[str] = set()

    for full, other_pieces, base, other_part in infos:
        # Dòng trùng của cùng một phim ("Zootopia 2" và "Phi Vụ Động Trời 2 (Zootopia 2)"): chung một phần tên VÀ cùng số
        # phần thì không phải phim khác trong loạt.
        if own_part is not None and own_part == other_part and set(pieces) & set(other_pieces):
            continue
        others.add(full)
        others.update(other_pieces)

        if base:
            others.add(base)

    for piece in pieces:
        if piece in others:
            shared.add(piece)
            shared.add(" ".join(word for word in piece.split() if not word.isdigit()))
    shared.discard("")

    if shared:
        logger.info("franchise_shared_names_detected", title=raw, shared=sorted(shared))

    return frozenset(shared)


def franchise_shared_names(title: str | None, other_titles: Iterable[str | None] = ()) -> frozenset[str]:
    """Các phần tên (đã bỏ dấu) của phim mà phim khác trong loạt cũng dùng, nên KHÔNG đủ để nói bài về phim này:
      - tên gốc khi tên phim kết thúc bằng dấu hiệu phần (xem part_marker: "Chị Chị Em Em 3" -> "chi chi em em");
      - phần tên (trước ":" / " - " / trong ngoặc) trùng một phần hoặc cả tên của phim KHÁC trong `other_titles`
        ("Thám Tử Kiên" khi có phim "Thám Tử Kiên" hoặc "Thám Tử Kiên 2: ..." đang theo dõi). Bản ghi trùng của chính phim này
        (cùng phần tên và cùng số phần) bị bỏ qua.
    Luôn xét thêm KNOWN_FRANCHISE_TITLES (phần trước không nằm trong bảng movies). Kết quả được nhớ theo (tên, danh sách tên phim
    khác) nên `other_titles` nên là tuple ổn định; mỗi lần phát hiện phim thuộc loạt chỉ ghi log một lần."""
    others = other_titles if isinstance(other_titles, tuple) else tuple(str(t) for t in other_titles if t)

    return _franchise_shared_cached(str(title or ""), others)


def _part_forms(value: str, *, spaced: bool) -> list[str]:
    """Các cách viết số phần `value` (chữ số "4") đứng sau tên gốc, đã bỏ dấu: số, số bằng chữ, "phần N" / "part N", và viết tắt
    "p4" / "pt4" / "p 4" / "pt 4" / "phần4". `spaced=False`: viết liền (dùng cho hashtag: "quyantang" + "phan4")."""
    words = [word for word, number in _FOLDED_NUMBER_WORDS.items() if number == value]
    forms = [value]

    for prefix in ("phan", "part"):
        forms.append(f"{prefix} {value}" if spaced else f"{prefix}{value}")

        for word in words:
            forms.append(f"{prefix} {word}" if spaced else f"{prefix}{word}")
    forms.extend(words)

    for prefix in ("p", "pt"):
        forms.append(f"{prefix}{value}")

        if spaced:
            forms.append(f"{prefix} {value}")

    if spaced:
        forms.append(f"phan{value}")

    return forms


def part_phrases(title: str | None) -> tuple[str, ...]:
    """Các cách viết cả "tên gốc + số phần" của phim có dấu hiệu phần (đã bỏ dấu, nguyên cụm): "quy an tang phan 4", "quy an
    tang part 4", "quy an tang 4", "quy an tang bon", "quy an tang p4", "quy an tang pt 4", "quy an tang phan4". Rỗng khi tên
    không có dấu hiệu phần.

    Args:
        title: Tiêu đề của mục đang xử lý.
    """
    info = _title_info(str(title or ""))
    base, value = info[2], info[3]

    if not base or not value:
        return ()

    return tuple(f"{base} {form}" for form in _part_forms(value, spaced=True))


@lru_cache(maxsize=2048)
def _part_hashtag_cached(raw: str) -> tuple[frozenset[str], tuple[str, ...]]:
    info = _title_info(raw)
    base, value = info[2], info[3]

    if not base or not value:
        return frozenset(), ()
    bases = {squash(base)}

    # Tên trong ngoặc ("Tee Yod" của "Quỷ Ăn Tạng 4: Hổ Tinh (Tee Yod)") + số phần: #teeyod4.
    for alias in re.findall(r"[(（]([^)）]+)[)）]", raw):
        marker = part_marker(alias)
        folded = " ".join(marker[0]) if marker else normalize_title(alias)

        if folded:
            bases.add(squash(folded))
    forms: list[str] = []

    for base_squashed in bases:
        for form in _part_forms(value, spaced=False):
            forms.append(base_squashed + form)
            forms.append("phim" + base_squashed + form)

    return frozenset(bases), tuple(forms)


def part_hashtag_forms(title: str | None) -> tuple[frozenset[str], tuple[str, ...]]:
    """(các tên gốc viết liền, các hashtag đầy đủ tên gốc + số phần) của phim có dấu hiệu phần. Tên gốc gồm tên gốc của phần đầu
    tên và tên trong ngoặc: "quyantang" / "teeyod"; hashtag: "quyantang4", "teeyod4", "quyantangphan4", "quyantangp4"...
    Rỗng khi tên không có dấu hiệu phần.

    Args:
        title: Tiêu đề của mục đang xử lý.
    """

    return _part_hashtag_cached(str(title or ""))


def part_suffix_phrases(title: str | None) -> tuple[str, ...]:
    """Các cách viết số phần (nguyên cụm, đã bỏ dấu) có thể đứng ngay sau hashtag tên gốc ("#chichiemem 3", "#quyantang phần 4").

    Args:
        title: Tiêu đề của mục đang xử lý.
    """
    info = _title_info(str(title or ""))

    if not info[2] or not info[3]:
        return ()

    return tuple(_part_forms(info[3], spaced=True))


@lru_cache(maxsize=2048)
def _short_names_cached(raw: str, shared: frozenset[str]) -> tuple[str, ...]:
    pieces = [*re.split(r"\s*[:：]\s*|\s+[-–]\s+", raw), *re.findall(r"[(（]([^)）]+)[)）]", raw)]

    if len(pieces) < 2:
        return ()
    names: list[str] = []

    for piece in pieces:
        words = [
            word for word in normalize_title(re.sub(r"[(（][^)）]*[)）]", "", piece)).split() if not word.isdigit()
        ]
        name = " ".join(words)
        long_enough = (len(words) >= 2 and len(squash(name)) >= 8) or (
            len(words) == 1 and len(name) >= SHORT_TITLE_MIN_SINGLE_WORD
        )

        if long_enough and name not in names and name != normalize_title(raw) and name not in shared:
            names.append(name)

    return tuple(names)


def short_title_names(
    title: str | None, other_titles: Iterable[str | None] = (), shared: frozenset[str] | None = None
) -> list[str]:
    """Các tên rút gọn (đã bỏ dấu) của phim có tên dạng "A: B" / "A - B" / "A (B)": A, B và tên trong ngoặc - hai chữ trở
    lên (từ 8 ký tự viết liền), hoặc một chữ từ SHORT_TITLE_MIN_SINGLE_WORD ký tự. Tên không có phần tách thì rỗng (đã có
    cổng tên đầy đủ). Phần tên dùng chung với phim khác trong loạt (franchise_shared_names) bị loại; bên gọi đã tính sẵn thì
    truyền `shared` để khỏi tính lại."""

    if shared is None:
        shared = franchise_shared_names(title, other_titles)

    return list(_short_names_cached(str(title or ""), shared))

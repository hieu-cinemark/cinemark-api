"""Luật độ liên quan tất định, áp dụng lúc ingest trước luật từ khoá và trước AI.

Luật bắt các lỗi rẻ mà model hay bỏ sót:

- `foreign_language_reason()`: phần chữ của bài (bỏ hashtag, mention, URL, emoji) rõ ràng không phải tiếng Việt. Thận
  trọng: chữ ngắn / mơ hồ thì không kết luận.
- `mentions_other_film()`: bài không nhắc phim đích nhưng nêu tên một phim khác đang theo dõi.
- Các luật quanh ngày công chiếu, tên rút gọn, gắn hashtag ké (xem từng hàm).

Bài viết bị loại vẫn được lưu qua topic Kafka `ingest_decisions` (lake), nên loại nhầm vẫn phát lại được. Chỉ đúng với
bài viết: bình luận bị loại không ghi vào lake, muốn lấy lại phải cào lại.
"""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Iterable
from datetime import timedelta
from functools import lru_cache

from app.core.time import parse_day
from app.domain.keywords import (
    has_all_hashtags,
    is_multi_hashtag,
    keyword_hashtags,
    normalize_hashtag,
    text_hashtags,
)
from app.services.relevance.film_phrases import STRONG_FILM_PHRASES
from app.services.relevance.release_window import (
    FRANCHISE_DISTINCT_BEFORE_DAYS,
    SHORT_TITLE_AFTER_DAYS,
    SHORT_TITLE_BEFORE_DAYS,
    franchise_shared_names,
    in_release_window,
    part_base,
    part_hashtag_forms,
    part_phrases,
    part_suffix_phrases,
    short_title_names,
)
from app.services.relevance.text_rules import (
    _VI_CHARS,
    contains_compact,
    contains_phrase,
    extract_hashtags,
    normalize_title,
    number_variants,
    squash,
    words_contain_compact,
)


def mentions_other_film(
    content: str | None, movie_title: str | None, keyword: str | None, other_titles: list[str]
) -> str | None:
    """Phim đang theo dõi khác mà bài này nêu tên, khi bài hoàn toàn không nhắc tới phim mục
    tiêu (tên phim hoặc từ khoá, không phân biệt dấu, tính cả dạng hashtag). Ngược lại là
    None. Bỏ qua tên ngắn hoặc lồng nhau: tên một-hai chữ như "Anh Hùng"/"Loạn Thế" là
    cụm từ thường ngày, còn "Út Lan" với "Út Lan 2" sẽ khớp lẫn nhau."""
    text = normalize_title(content)
    tags = extract_hashtags(content)
    own = normalize_title(movie_title)
    kw = normalize_title((keyword or "").lstrip("#"))

    if contains_phrase(text, own) or (own and contains_compact(text, squash(own), tags)):
        return None

    if kw and (contains_phrase(text, kw) or contains_compact(text, squash(kw), tags)):
        return None

    for title in other_titles:
        other = normalize_title(title)

        if len(other.split()) < 3 or not own or other in own or own in other:
            continue

        if contains_phrase(text, other) or contains_compact(text, squash(other), tags):
            return title

    return None


# Từ điện ảnh mạnh phải cách tên phim đích không quá chừng này từ: "Người Được Chọn dự kiến
# khởi chiếu" là về phim này, còn "...chưa phải người được chọn. Phim Madam T | Khởi chiếu
# 25.09" là bài của phim khác chỉ dùng cụm từ đó (gặp thật 2026-10-05).
_STRONG_PHRASE_WINDOW = 4
_QUOTE_PAIRS = (('"', '"'), ("“", "”"), ("'", "'"), ("‘", "’"), ("«", "»"))

# Từ vựng âm nhạc (đã bỏ dấu): tên phim trùng tên bài hát rất hay gặp ("Người Được Chọn" của Ali
# Hoàng Dương). Bài có các từ này chỉ được giữ bằng tín hiệu phim trực tiếp, không bằng ngoặc kép.
_MUSIC_PHRASES = (
    "bai hat",
    "ca khuc",
    "nghe nhac",
    "am nhac",
    "giai dieu",
    "ca tu",
    "lyric",
    "lyrics",
    "stream",
    "karaoke",
    "beat",
    "cover",
    "album",
    "single",
    "mv",
    "outnow",
    "out now",
    "rap",
    "rapviet",
    "trinh dien",
    "trinh bay",
    "san khau",
)


def _distinctive_title(title: str) -> bool:
    """Tên đủ đặc trưng để hashtag của nó là tín hiệu phim: từ ba chữ, hoặc viết liền dài từ 10 ký
    tự. Tên ngắn như "Anh Hùng"/"Loạn Thế" là cụm từ thường ngày, hashtag của chúng không nói lên gì.

    Args:
        title: Tiêu đề của mục đang xử lý.
    """

    return len(title.split()) >= 3 or len(squash(title)) >= 10


# Số phần phim một chữ số ("Út Lan 2", #TeeYod4) - không tính năm (#TraiBuonNguoi2026).
_SEQUEL_DIGIT_RE = re.compile(r"(?<!\d)\d(?!\d)")


def _film_specific_keyword_hashtag(tags: set[str], movie: dict) -> bool:
    """Bài mang một hashtag trùng từ khoá đang bật của phim (movie["keywords"]) mà từ khoá đó chỉ trỏ tới ĐÚNG
    phim này. Đo trên bài đang bị ẩn #TraiBuonNguoiMovie, #holinhtrangsibianmovuadinh, #CCEE3,
    #TeeYod4, #ThamTuKien2 là tín hiệu gần như chắc chắn mà Jev vẫn trả "uncertain" (caption chỉ có hashtag).
    Bỏ qua từ khoá mơ hồ - chính chúng kéo về phần lớn bài ẩn đúng:
      - phim có số phần mà từ khoá không có số (#PhimUtLan, #teeyod, #ThamTuKien -> bài của phần trước);
      - từ khoá chỉ là tên loạt phim, phần trước dấu ":" của tên (#ShaunTheSheep);
      - từ khoá mở đầu bằng tên viết tắt mà không có số (#hhcccasting - viết tắt dễ trùng);
      - từ khoá ngắn chung chung (dưới 10 ký tự viết liền, không có số, không phải dạng phim…/…movie: #memin)."""
    raw_title = str(movie.get("title") or "")
    aliases = {squash(normalize_title(str(k).lstrip("#"))) for k in movie.get("keywords") or ()} - {""}

    if not aliases & tags:
        return False
    sequel = bool(_SEQUEL_DIGIT_RE.search(normalize_title(raw_title))) or any(
        _SEQUEL_DIGIT_RE.search(a) for a in aliases
    )
    franchise = squash(normalize_title(raw_title.split(":", 1)[0])) if ":" in raw_title else None
    acronym = title_acronym(raw_title)

    for alias in aliases & tags:
        numbered = bool(_SEQUEL_DIGIT_RE.search(alias))

        if sequel and not numbered:
            continue

        if franchise and alias in (franchise, "phim" + franchise, franchise + "movie"):
            continue

        if acronym and alias.startswith(acronym) and not numbered:
            continue

        if len(alias) >= 10 or numbered or alias.startswith("phim") or alias.endswith("movie"):
            return True

    return False


# 19/11/2026 (đo trên 628 bài rà soát tay): hai tín hiệu đặc trưng mà luật cũ bỏ sót.
# - Tên viết tắt của phim (#amxhh, #NHSNH, CCEE3): chỉ tin khi từ viết tắt đủ dài (ACRONYM_MIN_LEN) - viết tắt ngắn dễ trùng.
#   Số phần phim là một "từ" của tên nên "Chị Chị Em Em 3" -> "ccee3" (khác "#CCEE" của hoạt hình Đám Cưới Mộng Mơ).
# - Hashtag chiến dịch của agency "<tên phim>by<agency>" (#congtrunhanchiabymoli, #ngayconconmebymoli): chỉ khi tên phim không có
#   phần phụ sau ":" (nếu có, phần đứng trước là tên loạt phim, dùng chung với phần cũ: #thamtukienbysunsee).
ACRONYM_MIN_LEN = 5
AGENCY_MIN_NAME_LEN = 8


def _agency_hashtag(tags: set[str], title: str | None) -> bool:
    raw = str(title or "")

    if re.search(r"[:(（]", raw):
        return False
    name = squash(normalize_title(raw))

    return len(name) >= AGENCY_MIN_NAME_LEN and any(
        tag.startswith(name + "by") and len(tag) > len(name) + 3 for tag in tags
    )


def film_context_reason(
    content: str | None,
    movie: dict | None = None,
    *,
    allow_title_hashtag: bool = False,
    allow_names: bool = True,
    other_titles: Iterable[str | None] = (),
) -> str | None:
    """Lý do bài được coi là nói về ĐÚNG phim đích (movie["title"]) như một phim chiếu rạp, hoặc
    None. Theo thứ tự:
      - "cast"/"director": tên đạo diễn/diễn viên (từ hai chữ trở lên), kể cả dạng hashtag
        (#StevenNguyen) - bỏ qua khi `allow_names=False` (tin đời tư của diễn viên cũng nhắc tên);
      - "keyword_hashtag": chỉ khi `allow_title_hashtag` - hashtag trùng một từ khoá đang bật chỉ trỏ tới đúng
        phim này (#TraiBuonNguoiMovie, #CCEE3), xem _film_specific_keyword_hashtag;
      - "phim_title": "phim <tên>" / "điện ảnh <tên>", kể cả dạng hashtag (#PhimNguoiDuocChon);
      - "strong_near_title": một từ điện ảnh mạnh (khởi chiếu, ra rạp, trailer, phòng vé...) cách
        tên phim không quá _STRONG_PHRASE_WINDOW từ;
      - "quoted_title": tên phim trong ngoặc kép VÀ bài có chữ "phim"/"điện ảnh" VÀ không có từ
        vựng âm nhạc - ngoặc kép đánh dấu tên tác phẩm, nhưng tác phẩm đó có thể là bài hát;
      - "title_hashtag": chỉ khi `allow_title_hashtag` - hashtag đúng bằng tên phim (#traibuonnguoi)
        và tên đủ đặc trưng. Caption TikTok/Threads thường chỉ có vậy, còn nội dung phim nằm trong
        video. Bên gọi tắt cờ này cho phim tên là cụm từ thông dụng (settings.strict_relevance_movie_slugs).

    Dùng khi AI không đưa ra phán quyết (tắt, vượt hạn mức ngày, lỗi) hoặc chỉ trả
    "uncertain". Trước 2026-10-05 lúc đó chỉ còn kiểm tra chuỗi con theo từ khoá, nên với tên
    phim là cụm từ thường ngày ("Người Được Chọn") mọi bài hát, bài tâm linh, bài tóm tắt phim
    khác dùng cụm từ đó đều lọt lên dashboard. Thà ẩn nhầm một bài thật (vẫn lưu, gán nhãn lại
    được) còn hơn để rác lên dashboard."""
    text = normalize_title(content)

    if not text:
        return None
    movie = movie or {}
    tags = extract_hashtags(content)

    for key in ("director", "cast") if allow_names else ():
        # Tách cả " và " / " and " / "&": đạo diễn "Khương Ngọc và Tấn Hoàng Thông" trước 17/10/2026 thành một tên dài
        # không bao giờ khớp. Cast lưu dạng JSON ('["Minh Hằng", ...]') - dấu ngoặc/nháy bị normalize_title bỏ đi.
        for name in re.split(r"[,;/|&\[\]\n]|\s+(?:và|and)\s+", str(movie.get(key) or "")):
            folded = normalize_title(name)
            # Tên một chữ quá dễ trùng ("Hiếu", "Linh") - chỉ tin tên từ hai chữ trở lên.
            if len(folded.split()) >= 2 and (contains_phrase(text, folded) or squash(folded) in tags):
                return key

    if allow_title_hashtag:
        acronym = title_acronym(movie.get("title"))

        if acronym and len(acronym) >= ACRONYM_MIN_LEN and (acronym in tags or contains_phrase(text, acronym)):
            return "acronym"

        if _agency_hashtag(tags, movie.get("title")):
            return "agency_hashtag"

    # Xét sau mọi tín hiệu theo tên phim để lý do cũ giữ nguyên; dùng cả khi bài không chứa nguyên văn tên phim.
    fallback_hashtag: str | None = None

    if allow_title_hashtag:
        if _film_specific_keyword_hashtag(tags, movie):
            fallback_hashtag = "keyword_hashtag"
        elif film_specific_hashtag(content, movie, other_titles, require_distinctive_bare=True):
            fallback_hashtag = "film_hashtag"

    title = normalize_title(movie.get("title"))

    if not title:
        return fallback_hashtag

    if not (contains_phrase(text, title) or contains_compact(text, squash(title), tags)):
        return fallback_hashtag

    if any(
        contains_compact(text, squash(prefix + title), tags) for prefix in ("phim ", "dien anh ", "movie ", "film ")
    ):
        return "phim_title"
    tokens = text.split()

    if _strong_phrase_near_title(tokens, title.split()):
        return "strong_near_title"
    has_film_word = any(token.startswith("phim") for token in tokens) or contains_phrase(text, "dien anh")
    has_music = any(contains_phrase(text, phrase) for phrase in _MUSIC_PHRASES)

    if has_film_word and not has_music and _quoted_title(content, title):
        return "quoted_title"

    if allow_title_hashtag and _distinctive_title(title) and squash(title) in tags:
        return "title_hashtag"

    return fallback_hashtag


# Tên phim là cụm từ thông dụng (settings.common_phrase_movie_slugs, 02/12/2026)
# "Trên Con Đường Mới" kéo về chúc tốt nghiệp, đường mới mở, bài giảng, MV... vì cụm từ dùng hằng ngày. strict thì quá tay (ẩn
# cả bài thật chỉ có #TrenConDuongMoi), nên chế độ này nhận: ngữ cảnh phim kể cả hashtag phim và tên diễn viên/đạo diễn, hoặc
# tên phim viết như tên riêng (Hoa Mỗi Chữ / IN HOA) đi kèm một từ về phim. Tên viết hoa một mình chưa đủ: tiêu đề YouTube viết
# hoa mọi chữ ("Mường Khương Trên Con Đường Mới").
_COMMON_PHRASE_FILM_WORD_RE = re.compile(
    r"\b(phim|rap|trailer|teaser|khoi chieu|dien anh|man anh|suat chieu|review|hau truong|poster|dao dien|dien vien|"
    r"nhan vat|vai dien|ra rap|movie|cinema|kiem duyet|t18|t16|t13|showbiz|"
    r"casting|khai may|cung may|thu vai|vao vai|nhap vai|hop vai|dong vai|vai chinh|vai nu|vai nam|ung vien|dan cast)\b"
)


def _proper_title(content: str | None, title: str | None) -> bool:
    raw = unicodedata.normalize("NFC", content or "")
    name = unicodedata.normalize("NFC", str(title or "")).strip()

    return bool(name) and (name in raw or name.upper() in raw)


# Từ chỉ địa danh / bất động sản đứng ngay trước tên phim ("huyện Đất Đỏ", "Bãi Đất Đỏ", "KCN Đất Đỏ") và từ rao bán đất: bài như vậy
# dùng tên phim theo nghĩa địa danh. "dự án" nằm trong STRONG_FILM_PHRASES nên "dự án khu đô thị Bãi Đất Đỏ" lọt strong_near_title.
_PLACE_PREFIX_WORDS = r"(?:huyen|thi tran|tt|xa|bai|kcn|vung|mien|khu|dan cu|trung tam|quan|duong|phuong|thon|ap)"
_REAL_ESTATE_RE = re.compile(r"\b(?:ban dat|mat tien|tho cu|so do|bat dong san|bds|kdt|kcn|khu cong nghiep|apec)\b")
# Lý do yếu: chỉ dựa vào từ vựng điện ảnh chung quanh tên, nên bài địa danh/bất động sản không được giữ bằng chúng.
_WEAK_COMMON_PHRASE_REASONS = ("strong_near_title", "quoted_title", "proper_title_film_word", "title_hashtag_film_word")


# Bài hát / cải lương / bài văn học sinh dùng tên phim làm tên tác phẩm ("Bài ca Đất Đỏ", "Tình Đất Đỏ Miền Đông"); ghi chú đạo diễn,
# diễn viên, dự án trong phần mô tả khiến chúng lọt strong_near_title. Không dùng _MUSIC_PHRASES: có "rap" (= "rạp" bỏ dấu).
_NON_FILM_WORK_PHRASES = (
    "cai luong",
    "sang tac",
    "pho nhac",
    "nhac loi",
    "bai ca",
    "provided to youtube",
    "khoa hoc xa hoi",
)


def _place_usage(content: str | None, title: str | None) -> bool:
    """Bài dùng tên phim theo nghĩa địa danh / bất động sản / tên bài hát-cải lương (chỉ để loại các lý do yếu).

    Args:
        content: Nội dung bài.
        title: Tên phim.
    """

    folded = normalize_title(content)
    name = normalize_title(title)

    if not name:
        return False

    if any(contains_phrase(folded, phrase) for phrase in _NON_FILM_WORK_PHRASES):
        return True

    if re.search(r"\b" + _PLACE_PREFIX_WORDS + r"\s+" + re.escape(name) + r"\b", folded):
        return True

    return bool(_REAL_ESTATE_RE.search(folded))


def common_phrase_reason(content: str | None, movie: dict | None, context_terms: Iterable[str] = ()) -> str | None:
    """Lý do bài nói về đúng phim có tên là cụm từ thông dụng, hoặc None (bài dùng cụm từ theo nghĩa thường).

    Args:
        content: Nội dung bài.
        movie: Phim đích (title, cast, director, keywords...).
        context_terms: Cụm đặc trưng của phim (đã bỏ dấu, vd. "vo thi sau" cho "Đất Đỏ", settings.common_phrase_context_terms):
            bài có hashtag đúng tên phim (#DatDo) hoặc tên phim trong ngoặc kép VÀ có một cụm này là bài của phim.
    """
    movie = movie or {}
    reason = film_context_reason(content, movie, allow_title_hashtag=True, allow_names=True)

    place_usage = _place_usage(content, movie.get("title"))

    if reason:
        if place_usage and reason in _WEAK_COMMON_PHRASE_REASONS:
            return None

        return reason

    # Các tín hiệu bên dưới đều yếu (từ vựng điện ảnh chung quanh tên): bài địa danh / bất động sản không được giữ bằng chúng.
    if place_usage:
        return None

    has_film_word = bool(_COMMON_PHRASE_FILM_WORD_RE.search(normalize_title(content)))

    if has_film_word and _proper_title(content, movie.get("title")):
        return "proper_title_film_word"

    # 22/12/2026: hashtag đúng bằng tên phim (#DatDo) - tên ngắn nên film_context_reason không tin hashtag một mình
    # (_distinctive_title) - đi kèm một từ về phim (casting, khai máy, vai, phim...) thì đủ.
    title_tag = squash(normalize_title(movie.get("title")))
    tags = extract_hashtags(content)

    if has_film_word and title_tag and title_tag in tags:
        return "title_hashtag_film_word"

    folded = normalize_title(content)
    has_context_term = any(contains_phrase(folded, term) or squash(term) in tags for term in context_terms if term)

    if (
        has_context_term
        and title_tag
        and (title_tag in tags or _quoted_title(content, normalize_title(movie.get("title"))))
    ):
        return "title_context_term"

    return None


def has_film_context(content: str | None, movie: dict | None = None) -> bool:
    """Xem film_context_reason.

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """

    return film_context_reason(content, movie) is not None


def _quoted_title(content: str | None, title: str) -> bool:
    raw = unicodedata.normalize("NFC", content or "")

    for left, right in _QUOTE_PAIRS:
        pattern = re.escape(left) + r"([^" + re.escape(right) + r"\n]{2,80})" + re.escape(right)

        if any(normalize_title(quoted) == title for quoted in re.findall(pattern, raw)):
            return True

    return False


def _phrase_spans(tokens: list[str], phrase: list[str]) -> list[tuple[int, int]]:
    """(vị trí bắt đầu, vị trí kết thúc + 1) của mọi lần `phrase` xuất hiện trong `tokens`."""
    size = len(phrase)
    spans = [(i, i + size) for i in range(len(tokens) - size + 1) if tokens[i : i + size] == phrase]

    if size > 1:
        # Dạng hashtag dính liền (#nguoiduocchon) là một token.
        joined = "".join(phrase)
        spans += [(i, i + 1) for i, token in enumerate(tokens) if joined in token]

    return spans


def _strong_phrase_near_title(tokens: list[str], title: list[str]) -> bool:
    title_spans = _phrase_spans(tokens, title)

    for phrase in STRONG_FILM_PHRASES:
        for start, end in _phrase_spans(tokens, phrase.split()):
            for t_start, t_end in title_spans:
                gap = start - t_end if start >= t_end else t_start - end
                if gap <= _STRONG_PHRASE_WINDOW:
                    return True

    return False


FULL_TITLE_MIN_WORDS = 3


def _has_digit_word(folded: str) -> bool:
    """Chuỗi đã bỏ dấu có một từ là chữ số.

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """

    for word in folded.split():
        if word.isdigit():
            return True

    return False


def full_title_variants(title: str | None) -> list[str]:
    """Xem _full_title_variants_cached (kết quả được nhớ theo tên, trả về bản sao danh sách).

    Args:
        title: Tiêu đề của mục đang xử lý.
    """

    return list(_full_title_variants_cached(str(title or "")))


@lru_cache(maxsize=4096)
def _full_title_variants_cached(title: str) -> tuple[str, ...]:
    """Các dạng tên phim đủ đặc trưng để quy tắc full_title chấp nhận (đã bỏ dấu, viết liền):
    - cả tên, khi từ FULL_TITLE_MIN_WORDS chữ trở lên;
    - phần trước dấu ":" / "(" khi phần đó có số phần phim - bài thường chỉ ghi "Quỷ Ăn Tạng 4" cho "QUỶ ĂN TẠNG 4: HỔ
      TINH (Tee Yod)" (hàng trăm bài như "Xem QUỶ ĂN TẠNG 4 chỉ từ 40.000Đ/vé" bị ẩn). Phần trước dấu ":"
      KHÔNG có số ("Thám Tử Kiên", "Shaun the Sheep") là tên loạt phim - bài phần cũ - nên không tính.

    Args:
        title: Tiêu đề của mục đang xử lý.
    """
    raw = title
    variants: list[str] = []
    words = normalize_title(raw).split()
    sources: list[str] = []

    if len(words) >= FULL_TITLE_MIN_WORDS:
        variants.append("".join(words))
        sources.append(raw)
    head_raw = re.split(r"[:(（]", raw, maxsplit=1)[0]
    head = normalize_title(head_raw).split()

    if len(head) >= 2 and _SEQUEL_DIGIT_RE.search(" ".join(head)):
        squashed = "".join(head)

        if squashed not in variants:
            variants.append(squashed)
            sources.append(head_raw)

    # Dạng chữ số của số đếm ("Thứ Ba" -> "thứ 3") từ ba chữ trở lên: dạng chữ ("thứ ba") viết liền dễ dính sang chữ kế bên
    # nên không nằm ở đây (mentions_full_title so riêng theo nguyên cụm), tên hai chữ cũng quá ngắn để so viết liền.
    for source in sources:
        for variant in number_variants(source):
            folded = normalize_title(variant)
            squashed = squash(folded)

            if _has_digit_word(folded) and len(folded.split()) >= FULL_TITLE_MIN_WORDS and squashed not in variants:
                variants.append(squashed)

    return tuple(variants)


def mentions_full_title(content: str | None, title: str | None) -> bool:
    """Bài có đủ tên phim (bỏ dấu/hoa thường/khoảng trắng/dấu câu) - xem full_title_variants. Tên ngắn ("Mẹ Mìn", "Huyết
    Thống", "Loạn Thế") trùng từ ngữ thường ngày nên không tính. Tên kết thúc bằng số không khớp khi ngay sau là chữ số
    khác ("quyantang4" không khớp "quyantang40")."""
    spaced = normalize_title(content)
    words = normalize_title(title).split()
    # So theo từng từ trước: khi dính liền chữ, số phần phim dính vào số đứng sau ("chị chị em em 3 - 6/10" -> "...em36").
    if len(words) >= FULL_TITLE_MIN_WORDS and contains_phrase(spaced, " ".join(words)):
        return True
    tags = extract_hashtags(content)

    if any(contains_compact(spaced, squash(variant), tags) for variant in full_title_variants(title)):
        return True

    # Số đếm viết bằng chữ ("chị chị em em ba"): phải khớp nguyên cụm, không so viết liền ("#chichiemem #bayngotngao").
    if len(words) >= FULL_TITLE_MIN_WORDS:
        for variant in number_variants(title):
            folded = normalize_title(variant)

            if not _has_digit_word(folded) and contains_phrase(spaced, folded):
                return True

    return False


def mentions_keyword_or_title(content: str | None, keywords: Iterable[str | None], title: str | None) -> bool:
    """Bài có chứa ĐẦY ĐỦ một trong các từ khoá của phim, hoặc đầy đủ tên phim không - so sau
    khi bỏ dấu/hoa thường/khoảng trắng/dấu câu, nên "#PhimNguoiDuocChon", "phim Người Được
    Chọn" và "PHIM NGƯỜI ĐƯỢC CHỌN" đều khớp từ khoá "#PhimNguoiDuocChon". Từ khoá nối bằng "+"
    cần đủ mọi phần (giống contains_keyword). `keywords` nên gồm mọi từ khoá đang bật của phim
    (mọi nền tảng): tên dài hay được viết theo từ khoá ngắn ("Thám Tử Kiên 2" cho "Thám Tử Kiên:
    Lời Nguyền Hoàng Kim").

    Cổng đầu tiên của ingest, trước AI: ngày 2026-10-05 tìm kiếm Facebook trả về bài bàn về
    một phim truyền hình khác (không có chữ nào của "Người Được Chọn") và AI vẫn gán
    "related" 0,65-0,72. Không chứa từ khoá lẫn tên phim thì loại luôn, không tốn lời gọi AI."""
    spaced = normalize_title(content)
    text = squash(spaced)

    if not text:
        return False
    # Tên tài khoản @ (@meminmovie) viết dính liền như hashtag: vẫn là dấu hiệu nhắc phim.
    tags = extract_hashtags(content) | _mention_handles(content)

    for keyword in keywords:
        if is_multi_hashtag(keyword):
            raw_parts = keyword_hashtags(keyword)
        else:
            raw_parts = (keyword or "").split("+")
        parts = [squash(normalize_title(part)) for part in raw_parts]
        parts = [part for part in parts if part]

        if parts and all(contains_compact(spaced, part, tags) for part in parts):
            return True
    folded_title = squash(normalize_title(title))

    if not folded_title:
        return False

    if contains_compact(spaced, folded_title, tags):
        return True

    # Biến thể số đếm: chỉ khớp nguyên cụm từ / nguyên hashtag, riêng dạng chữ số của tên từ ba chữ so viết liền được.

    for variant in number_variants(title):
        if _variant_matches(spaced, text, tags, normalize_title(variant)):
            return True

    return False


def _variant_matches(spaced: str, squashed_text: str, tags: set[str], folded_variant: str) -> bool:
    """Biến thể số đếm của tên (đã bỏ dấu, cách nhau dấu cách) có trong bài: nguyên cụm từ có ranh giới chữ, trùng nguyên một
    hashtag, hoặc - chỉ khi biến thể có chữ số và từ ba chữ trở lên - nằm trong chuỗi viết liền. Tên ngắn viết liền dễ trùng
    ("Hai Phượng" -> "2phuong" trong "Có 2 phương án")."""

    if contains_phrase(spaced, folded_variant):
        return True
    squashed = squash(folded_variant)

    if squashed in tags:
        return True

    return (
        _has_digit_word(folded_variant)
        and len(folded_variant.split()) >= FULL_TITLE_MIN_WORDS
        and squashed in squashed_text
    )


# 19/11/2026: phim tên mơ hồ (settings.ambiguous_title_movie_slugs) bị tắt luật "đủ tên phim" nên bài thật như "review Bò Sữa Bay",
# "pass 3 vé bò sữa bay", "CINETOUR BÒ SỮA BAY" bị ẩn. Mở lại CÓ ĐIỀU KIỆN: đủ tên phim (từ FULL_TITLE_MIN_WORDS chữ) VÀ có từ chỉ
# việc xem/đánh giá phim ở rạp. Phim "chặt" (strict) không dùng luật này.
_CINEMA_INTENT_PHRASES = (
    "review",
    "spoil",
    "seeding",
    "cinetour",
    "teaser",
    "trailer",
    "suat chieu",
    "khoi chieu",
    "cong chieu",
    "ra rap",
    "di xem",
    "di coi",
    "pass ve",
    "mua ve",
    "dat ve",
    "bom tan",
    "phim dien anh",
)


def mentions_full_title_with_intent(content: str | None, title: str | None) -> bool:
    if not mentions_full_title(content, title):
        return False
    text = normalize_title(content)

    return any(contains_phrase(text, phrase) for phrase in _CINEMA_INTENT_PHRASES)


def _short_title_scope(
    movie: dict, other_titles: Iterable[str | None], shared: frozenset[str] | None = None
) -> tuple[list[str], int, bool]:
    """(các tên rút gọn dùng được, số ngày cửa sổ trước ngày chiếu, có phải phim thuộc loạt). Phim thuộc loạt (có phần tên
    dùng chung với phim khác, xem franchise_shared_names) chỉ nhận phần phân biệt từ hai chữ trở lên, với cửa sổ rộng hơn."""
    title = movie.get("title")

    if shared is None:
        shared = franchise_shared_names(title, other_titles)
    names = short_title_names(title, shared=shared)

    if shared:
        return [name for name in names if len(name.split()) >= 2], FRANCHISE_DISTINCT_BEFORE_DAYS, True

    return names, SHORT_TITLE_BEFORE_DAYS, False


def _in_short_window(movie: dict, posted_at: object, before_days: int) -> bool:
    released, posted = parse_day(movie.get("released_at")), parse_day(posted_at)

    if not released or not posted:
        return False

    return released - timedelta(days=before_days) <= posted <= released + timedelta(days=SHORT_TITLE_AFTER_DAYS)


def mentions_short_title(
    content: str | None,
    movie: dict | None,
    posted_at: object,
    other_titles: Iterable[str | None] = (),
    shared: frozenset[str] | None = None,
) -> bool:
    """Bài nhắc tên rút gọn của phim (chữ hoặc hashtag) và đăng trong [công chiếu - SHORT_TITLE_BEFORE_DAYS, công chiếu
    + SHORT_TITLE_AFTER_DAYS]. Không có ngày công chiếu / ngày đăng thì không nhận. Phim thuộc loạt (`other_titles` là tên
    các phim đang theo dõi khác): phần tên dùng chung không tính; phần phân biệt ("lời nguyền hoàng kim") khớp cả khi nằm
    trong một hashtag dài hơn (#thamtukienloinguyenhoangkim) và cửa sổ trước là FRANCHISE_DISTINCT_BEFORE_DAYS."""
    movie = movie or {}
    names, before_days, franchise = _short_title_scope(movie, other_titles, shared)

    if not _in_short_window(movie, posted_at, before_days):
        return False
    text = normalize_title(content)

    if not text:
        return False
    tags = extract_hashtags(content)

    for name in names:
        if contains_phrase(text, name):
            return True

        if franchise and any(squash(name) in tag for tag in tags):
            return True

        if not franchise and squash(name) in tags:
            return True

    return False


def short_title_hashtag(
    content: str | None,
    movie: dict | None,
    posted_at: object,
    other_titles: Iterable[str | None] = (),
    shared: frozenset[str] | None = None,
) -> bool:
    """Bài có hashtag là tên rút gọn nhiều chữ của phim (từ hai chữ, 8 ký tự viết liền - không bao giờ tên một chữ) hoặc tên đó
    kèm "by<agency>" (#thamtukienbyriviu), đăng trong cửa sổ của tên. Phim thuộc loạt: chỉ phần phân biệt, hashtag chứa nó
    là đủ. Tín hiệu mạnh như hashtag riêng của phim."""
    movie = movie or {}
    names, before_days, franchise = _short_title_scope(movie, other_titles, shared)

    if not _in_short_window(movie, posted_at, before_days):
        return False
    tags = extract_hashtags(content)

    for name in names:
        squashed = squash(name)

        if len(name.split()) < 2 or len(squashed) < AGENCY_MIN_NAME_LEN:
            continue

        for tag in tags:
            if franchise and squashed in tag:
                return True

            if tag == squashed or (tag.startswith(squashed + "by") and len(tag) > len(squashed) + 3):
                return True

    return False


# Bài chỉ gắn tên phim bằng hashtag (hashtag_only, 15/12/2026)
# Trang showbiz nhét hashtag phim (#MeMin, #PhimMeMin) vào tin đồn không liên quan, và caption chỉ bình luận ảnh/clip
# ("Dữ dữ #minhhang #memin") cũng lọt vào "related" vì cổng tên/từ khoá chấp nhận tên phim nằm trong hashtag. Luật này
# xét RIÊNG phần chữ (đã bỏ URL, @mention, hashtag): phần chữ phải nhắc phim (tên/từ khoá/viết tắt/tên rút gọn) hoặc có
# từ ngữ điện ảnh, không thì chỉ là bài ké hashtag.
HASHTAG_ONLY_REASON = "hashtag_only"

NO_MENTION_REASON = "no_mention"

BEFORE_CAMPAIGN_REASON = "before_campaign"
# Lý do giữ của mention_check coi là nhắc RÕ phim: bài cũ (casting, công bố dự án từ sớm) vẫn giữ, không ẩn before_campaign.
# Bài có ĐỦ mọi hashtag của một từ khoá nhiều hashtag, trong đó có hashtag riêng của phim (vd. tên phim + tên diễn viên).
MULTI_HASHTAG_REASON = "keyword_hashtags_all"
STRONG_MENTION_KEEPS = ("plain_mention", "film_hashtag", MULTI_HASHTAG_REASON)

# Bài đăng sớm hơn ngày công chiếu chừng này ngày thì không thể nói về phim (quảng bá thường chỉ vài tháng trước chiếu).
BEFORE_CAMPAIGN_DAYS = 365

# Từ ngữ điện ảnh bổ sung ngoài STRONG_FILM_PHRASES (đã bỏ dấu). "phim" đứng một mình chấp nhận được ở đây vì phần chữ đã
# bỏ hashtag; "rạp" và "vé" xét riêng có dấu (_ACCENTED_FILM_RE) vì bỏ dấu thì trùng "rap" (nhạc) và "về".
_HASHTAG_ONLY_FILM_PHRASES = (
    *STRONG_FILM_PHRASES,
    "phim",
    "dang chieu",
    "vo vai",
    "dong vai",
    "canh quay",
    "movie",
    "film",
    "cinema",
    "review",
    "suat chieu",
    "cinetour",
    "khung hinh",
    "premiere",
    "fim",
)

# "rạp", "vé", "vai" xét có dấu: bỏ dấu thì trùng "rap" (nhạc), "về", "vài".
_ACCENTED_FILM_RE = re.compile(r"(?<!\w)(?:rạp|vé|vai)(?!\w)")

# Từ điện ảnh nằm TRONG hashtag (đã bỏ dấu, viết liền): #phimkinhdi, #reviewphim, #rapphim, #dienanhviet, #movie, #cinetour.
_HASHTAG_FILM_PARTS = (
    "phim",
    "movie",
    "film",
    "cinema",
    "cinetour",
    "dienanh",
    "rapchieu",
    "rapphim",
    "review",
    "trailer",
    "teaser",
    "premiere",
)

# Hashtag mở đầu bằng tên cụm rạp: #cgv, #cinestar, #lottecinema, #galaxycinema, #bhdstar, #betacinemas, #megags.
_CINEMA_CHAIN_PREFIXES = ("cgv", "cinestar", "lotte", "galaxy", "bhd", "beta", "megags")

_URL_MENTION_RE = re.compile(r"https?://\S+|www\.\S+|@\S+")

_HASHTAG_RE = re.compile(r"#\S+")

# Dấu trang trí chen giữa hai chữ cái của tên in kiểu cách ("MÌ:N", "Q.U.Ỷ", "M*Ẹ").
_STYLISED_PUNCT_RE = re.compile(r"(?<=\w)[:.*_·'’`~^\-](?=\w)")


def plain_text_without_hashtags(content: str | None) -> str:
    """Phần chữ của bài sau khi bỏ URL, @mention và mọi hashtag, rồi gỡ dấu trang trí chen giữa chữ cái ("MÌ:N" -> "MÌN",
    "Q.U.Ỷ" -> "QUỶ"). Chưa bỏ dấu tiếng Việt (NFC, giữ hoa thường)."""
    text = unicodedata.normalize("NFC", content or "")
    text = _URL_MENTION_RE.sub(" ", text)
    text = _HASHTAG_RE.sub(" ", text)

    return _STYLISED_PUNCT_RE.sub("", text)


def _squash_keep_accents(text: str) -> str:
    """Chữ thường, bỏ mọi khoảng trắng/dấu câu nhưng GIỮ dấu tiếng Việt - để "mẹ min" không khớp "mẹ mìn".

    Args:
        text: Văn bản đầu vào.
    """

    return re.sub(r"[\W_]+", "", unicodedata.normalize("NFC", text).lower())


def _contains_compact_accented(plain: str, name: str) -> bool:
    """Như contains_compact nhưng GIỮ dấu tiếng Việt và không có hashtag (phần chữ đã bỏ hashtag): các từ liên tiếp của
    `plain` ghép lại đúng bằng `name` viết liền, đầu và cuối đúng ranh giới từ ("đạt đỏ" không khớp "Đất Đỏ").

    Args:
        plain: Phần chữ của bài (plain_text_without_hashtags).
        name: Tên phim / từ khoá cần tìm.
    """

    compact = _squash_keep_accents(name)

    if not compact:
        return False
    words = [_squash_keep_accents(word) for word in re.findall(r"[^\W_]+", unicodedata.normalize("NFC", plain))]

    return words_contain_compact([word for word in words if word], compact)


def _plain_mentions_name(plain: str, name: str | None) -> bool:
    """Phần chữ có chứa `name` (tên phim hoặc từ khoá, nối bằng "+" hoặc nhiều hashtag thì cần đủ mọi phần). Khớp theo dạng viết liền: có dấu
    thì phải đúng dấu; phần chữ hoàn toàn không có dấu tiếng Việt (gõ không dấu) thì so theo dạng bỏ dấu."""
    if is_multi_hashtag(name):
        parts = keyword_hashtags(name)
    else:
        parts = [part for part in str(name or "").split("+") if part.strip()]

    if not parts:
        return False
    has_accents = any(ch in _VI_CHARS for ch in plain.lower())

    for part in parts:
        if has_accents:
            matched = _contains_compact_accented(plain, part)
        else:
            matched = contains_compact(normalize_title(plain), squash(normalize_title(part)))

        # Số đếm viết bằng chữ hay chữ số tương đương ("thứ ba" = "thứ 3"): khớp nguyên cụm từ; dạng chữ số của tên từ ba chữ
        # trở lên so viết liền được, dạng chữ không (viết liền dễ dính sang chữ kế bên: "em em ba" trong "em em bao").
        for variant in number_variants(part):
            if matched:
                break
            matched = _plain_has_variant(plain, variant, has_accents)

        if not matched:
            return False

    return True


def _plain_has_variant(plain: str, variant: str, has_accents: bool) -> bool:
    """Biến thể số đếm `variant` (chữ thường, giữ dấu) của tên có trong phần chữ: nguyên cụm từ, hoặc viết liền khi biến thể có
    chữ số và từ ba chữ trở lên. Phần chữ có dấu tiếng Việt thì so giữ dấu, không thì so bỏ dấu."""

    if has_accents:
        spaced = " ".join(re.findall(r"\w+", unicodedata.normalize("NFC", plain).lower()))
        squashed_variant = _squash_keep_accents(variant)
        squashed_plain = _squash_keep_accents(plain)
        folded = variant
    else:
        spaced = normalize_title(plain)
        folded = normalize_title(variant)
        squashed_variant = squash(folded)
        squashed_plain = squash(spaced)

    if contains_phrase(spaced, folded):
        return True

    return (
        _has_digit_word(folded) and len(folded.split()) >= FULL_TITLE_MIN_WORDS and squashed_variant in squashed_plain
    )


def plain_has_film_word(plain: str) -> bool:
    """Phần chữ (đã bỏ hashtag) có từ ngữ điện ảnh: phim, rạp, vé, đang chiếu, trailer, vô vai..."""
    folded = normalize_title(plain)

    if any(contains_phrase(folded, phrase) for phrase in _HASHTAG_ONLY_FILM_PHRASES):
        return True

    return bool(_ACCENTED_FILM_RE.search(plain.lower()))


def hashtag_has_film_word(content: str | None) -> bool:
    """Có hashtag mang từ điện ảnh (#phimkinhdi, #reviewphim, #rapphim, #movie, #cinetour) hoặc tên cụm rạp (#cinestar, #cgv)."""

    for tag in extract_hashtags(content):
        if any(part in tag for part in _HASHTAG_FILM_PARTS):
            return True

        if tag.startswith(_CINEMA_CHAIN_PREFIXES):
            return True

    return False


def _mention_handles(content: str | None) -> set[str]:
    """Các @handle của bài ở dạng bỏ dấu, viết liền (không có dấu @)."""
    raw = unicodedata.normalize("NFC", content or "")

    return {squash(normalize_title(handle)) for handle in re.findall(r"@([\w.]+)", raw)} - {""}


def _within_one_edit(left: str, right: str) -> bool:
    """Hai chuỗi giống nhau hoặc khác đúng một ký tự (thêm / bớt / đổi) - bắt hashtag gõ sai "#giaokevoiquy"."""

    if left == right:
        return True

    if abs(len(left) - len(right)) > 1:
        return False

    if len(left) > len(right):
        left, right = right, left
    i = 0

    while i < len(left) and left[i] == right[i]:
        i += 1

    if len(left) == len(right):
        return left[i + 1 :] == right[i + 1 :]

    return left[i:] == right[i + 1 :]


# Tên tài khoản chính thức của phim: @meminmovie, @phimmemin, @meminofficial.
_FILM_ACCOUNT_SUFFIXES = ("movie", "phim", "film", "official")

_TYPO_MIN_LEN = 10


SHARED_ACRONYM_MIN_LEN = 3


@lru_cache(maxsize=2048)
def _squashed_shared(names: frozenset[str]) -> frozenset[str]:
    squashed = {squash(name) for name in names}

    # Viết tắt của phần dùng chung ("chi chi em em" -> "ccee") cũng dùng chung; viết tắt dưới 3 ký tự quá ngắn nên bỏ qua.
    for name in names:
        acronym = "".join(word[0] for word in name.split())

        if len(acronym) >= SHARED_ACRONYM_MIN_LEN:
            squashed.add(acronym)

    return frozenset(squashed - {""})


@lru_cache(maxsize=2048)
def _shared_tag_forms(shared: frozenset[str]) -> frozenset[str]:
    """Các dạng hashtag chỉ là phần tên dùng chung (#thamtukien, #phimthamtukien, #thamtukienmovie)."""
    forms: set[str] = set()

    for name in shared:
        forms.update({name, "phim" + name, name + "movie"})

    return frozenset(forms)


def part_hashtag(content: str | None, title: str | None) -> bool:
    """Bài có hashtag là tên gốc + số phần của phim (#quyantang4, #teeyod4 với tên trong ngoặc, #quyantangphan4, #quyantangp4)
    hoặc các dạng đó kèm "by<agency>", hoặc hashtag tên gốc theo sau là số phần ở dạng chữ rời ("#chichiemem 3", "#quyantang
    phần 4"). Đúng phần phim nên là tín hiệu riêng của phim dù tên gốc dùng chung với phần cũ; tên không có số phần thì False."""
    bases, forms = part_hashtag_forms(title)

    if not forms:
        return False
    tags = extract_hashtags(content)

    for tag in tags:
        if tag in forms:
            return True

        for form in forms:
            if tag.startswith(form + "by") and len(tag) > len(form) + 3:
                return True
    suffixes = part_suffix_phrases(title)
    raw = unicodedata.normalize("NFC", content or "")

    for match in re.finditer(r"#(\w+)([^#\n]{0,24})", raw):
        if squash(normalize_title(match.group(1))) not in bases:
            continue
        rest = normalize_title(match.group(2))

        for suffix in suffixes:
            if rest == suffix or rest.startswith(suffix + " "):
                return True

    return False


def film_specific_hashtag(
    content: str | None,
    movie: dict | None,
    other_titles: Iterable[str | None] = (),
    shared_names: frozenset[str] | None = None,
    *,
    require_distinctive_bare: bool = False,
) -> bool:
    """Bài có hashtag chỉ trỏ tới đúng phim: hashtag tên phim (#phimmemin, #meminmovie, #giaokeovoiquy), hashtag trùng từ khoá
    đặc trưng, hoặc hashtag chiến dịch "<tên phim>by<agency>". Dùng để soi các bài hashtag_only có thể bị ẩn nhầm."""
    movie = movie or {}

    if shared_names is None:
        shared_names = franchise_shared_names(movie.get("title"), other_titles)
    shared = _squashed_shared(shared_names)
    tags = extract_hashtags(content) - _shared_tag_forms(shared)
    normalized_title = normalize_title(movie.get("title"))
    title = squash(normalized_title)
    bare = {*(squash(variant) for variant in full_title_variants(movie.get("title")))}

    if not require_distinctive_bare or _distinctive_title(normalized_title):
        bare.add(title)
    bare |= {squash(normalize_title(variant)) for variant in number_variants(movie.get("title"))}
    # Từng phần của tên chia bởi ":" / "(" ("Mẹ Mìn", "Giao Kèo Với Quỷ"): #giaokeovoiquy đứng một mình là đặc trưng, còn
    # #memin đứng một mình thì chung chung - chỉ dạng #phimmemin / #meminmovie mới tính cho tên ngắn.
    pieces = [normalize_title(piece) for piece in re.split(r"[:(（)）]", str(movie.get("title") or ""))]
    prefixed = {squash(piece) for piece in pieces if piece}
    bare |= {squash(piece) for piece in pieces if len(piece.split()) >= 3}
    # Phần tên dùng chung với phim khác trong loạt không phải hashtag riêng của phim này.
    prefixed -= shared
    bare -= shared | {""}

    if tags & bare:
        return True

    if part_hashtag(content, movie.get("title")):
        return True
    # Viết tắt cả tên kèm số phần ("ccee3" của "Chị Chị Em Em 3"): hashtag này là phim đúng phần đang xét.
    acronym = title_acronym(movie.get("title"))

    if acronym and len(acronym) >= ACRONYM_MIN_LEN and acronym in tags and acronym not in shared:
        return True

    for name in prefixed | bare:
        if ("phim" + name) in tags or (name + "movie") in tags or ("ost" + name) in tags:
            return True
    # Hashtag tên phim gõ sai một ký tự (#giaokevoiquy cho "Giao Kèo Với Quỷ"): chỉ với dạng viết liền từ 10 ký tự.
    for name in bare:
        if len(name) >= _TYPO_MIN_LEN and any(_within_one_edit(tag, name) for tag in tags):
            return True
    # @tài khoản chính thức của phim: chứa tên phim kèm hậu tố phim/movie/official.
    for handle in _mention_handles(content):
        for name in prefixed | bare:
            if name in handle and any(suffix in handle for suffix in _FILM_ACCOUNT_SUFFIXES):
                return True

    if _film_specific_keyword_hashtag(tags, movie):
        return True

    return _agency_hashtag(tags, movie.get("title"))


# Hai chữ cuối của tên diễn viên từ ba chữ phải dài chừng này ký tự viết liền mới dùng riêng.
CAST_SHORT_MIN_LEN = 6


def cast_name_mentioned(content: str | None, movie: dict | None) -> bool:
    """Bài nhắc tên đạo diễn/diễn viên của phim ở BẤT KỲ đâu: trong chữ, @mention ("@Minh Hằng") hoặc hashtag
    (#minhhang, #NhatKimAnh). Chỉ tin tên từ hai chữ trở lên (tên một chữ như "Linh" quá dễ trùng). Dữ liệu cast/director
    lưu trong bảng movies (cast là chuỗi JSON)."""
    movie = movie or {}
    text = normalize_title(content)
    tags = extract_hashtags(content)
    handles = _mention_handles(content)

    for key in ("director", "cast"):
        for name in re.split(r"[,;/|&\[\]\n]|\s+(?:và|and)\s+", str(movie.get(key) or "")):
            folded = normalize_title(name)
            words = folded.split()

            if len(words) < 2:
                continue
            candidates = [folded]

            # Tên từ ba chữ ("Nguyễn Cao Kỳ Duyên") hay được gọi bằng hai chữ cuối ("Kỳ Duyên", #kyduyen).
            if len(words) >= 3 and len(squash(" ".join(words[-2:]))) >= CAST_SHORT_MIN_LEN:
                candidates.append(" ".join(words[-2:]))

            for candidate in candidates:
                if contains_phrase(text, candidate) or squash(candidate) in tags:
                    return True

                # @minhhang2206, @casinhatkimanh: handle chứa tên viết liền.
                if any(squash(candidate) in handle for handle in handles):
                    return True

    return False


def shared_hashtag_forms(title: str | None, other_titles: Iterable[str | None] = ()) -> frozenset[str]:
    """Các dạng hashtag chỉ là phần tên dùng chung với phim khác trong loạt; phim không thuộc loạt thì rỗng."""
    shared_names = franchise_shared_names(title, other_titles)

    if not shared_names:
        return frozenset()

    return _shared_tag_forms(_squashed_shared(shared_names))


def matches_multi_hashtag_keyword(
    content: str | None,
    keywords: Iterable[str | None],
    title: str | None,
    shared_forms: frozenset[str] = frozenset(),
) -> bool:
    """Bài có đủ mọi hashtag của một từ khoá nhiều hashtag, và từ khoá đó có hashtag riêng của phim: trùng tên phim hoặc trùng
    một từ khoá một hashtag của phim, đồng thời không phải phần tên dùng chung trong loạt (`shared_forms`). Từ khoá kiểu
    "#phimviet #TenDienVien" không đủ, bài đi theo luật thường.

    Args:
        content: Nội dung bài.
        keywords: Các từ khoá của phim.
        title: Tên phim.
        shared_forms: Dạng hashtag của phần tên dùng chung (mặc định rỗng).
    """
    keyword_list = [str(keyword).strip() for keyword in keywords if keyword]
    film_forms = {normalize_hashtag(title)}

    for keyword in keyword_list:
        if keyword.startswith("#") and not is_multi_hashtag(keyword):
            film_forms.add(normalize_hashtag(keyword))
    film_forms -= shared_forms
    film_forms.discard("")
    found = text_hashtags(content)

    for keyword in keyword_list:
        if not has_all_hashtags(keyword, found):
            continue

        for tag in keyword_hashtags(keyword):
            if normalize_hashtag(tag) in film_forms:
                return True

    return False


def mention_check(
    content: str | None,
    movie: dict | None,
    keywords: Iterable[str | None] = (),
    posted_at: object = None,
    author_affinity: bool = False,
    other_titles: Iterable[str | None] = (),
) -> tuple[str | None, str | None]:
    """(lý do ẩn, lý do giữ) của bài theo bằng chứng nói về phim; đúng một trong hai khác None. Theo thứ tự:
      0. bài có đủ mọi hashtag của một từ khoá nhiều hashtag có hashtag riêng của phim -> giữ "keyword_hashtags_all";
      1. phần chữ (bỏ URL, @mention, hashtag) có tên phim đầy đủ, từ khoá không phải hashtag, tên viết tắt hoặc tên rút gọn
         (cùng cửa sổ ngày với mentions_short_title) -> giữ "plain_mention";
      2. phim không được nhắc ở đâu cả, kể cả hashtag: giữ "affinity" nếu tác giả hay nhắc phim (author_affinity), không
         thì ẩn "no_mention";
      3. phim chỉ nằm trong hashtag: giữ nếu có hashtag đặc trưng của phim ("film_hashtag"), có tên diễn viên/đạo diễn
         ("cast"), phần chữ có từ ngữ điện ảnh ("film_word") hoặc tác giả hay nhắc phim ("affinity"); không thì ẩn
         "hashtag_only".
    `keywords`: từ khoá bắt đầu bằng "#" không tính ở bước 1, vì chính hashtag mới là thứ cần nghi ngờ. author_affinity do
    bên gọi tính (cần dữ liệu nhiều bài, ingest không có).
    `other_titles`: tên các phim đang theo dõi khác. Phần tên dùng chung với phim khác trong loạt ("Thám Tử Kiên" của "Thám Tử
    Kiên: Lời Nguyền Hoàng Kim", "Chị Chị Em Em" của "Chị Chị Em Em 3") không tính là nhắc phim này, kể cả trong từ khoá và hashtag:
    bài phải mang phần phân biệt. Bài chỉ có phần dùng chung là "no_mention"."""
    movie = movie or {}
    plain = plain_text_without_hashtags(content)
    title = movie.get("title")
    keyword_list = [str(keyword).strip() for keyword in keywords if keyword and str(keyword).strip()]
    shared_names = franchise_shared_names(title, other_titles)
    shared_forms: frozenset[str] = frozenset()

    if shared_names:
        # Từ khoá chỉ gồm phần dùng chung (hay viết tắt của nó) không chứng tỏ bài nói về phim này; từ khoá có thêm chữ phân
        # biệt hoặc số phần ("Thị Mầu Chị Chị Em Em", "Thám Tử Kiên 2") vẫn tính.
        shared_forms = _shared_tag_forms(_squashed_shared(shared_names))
        kept_keywords: list[str] = []

        for keyword in keyword_list:
            if "+" in keyword or squash(normalize_title(keyword.lstrip("#"))) not in shared_forms:
                kept_keywords.append(keyword)
        keyword_list = kept_keywords

    if matches_multi_hashtag_keyword(content, keyword_list, title, shared_forms):
        return None, MULTI_HASHTAG_REASON

    if _plain_mentions_name(plain, title):
        return None, "plain_mention"
    plain_folded = normalize_title(plain)

    # Phim có số phần ("Quỷ Ăn Tạng 4: Hổ Tinh"): bài viết "quỷ ăn tạng phần 4" / "quỷ ăn tạng 4" / "quỷ ăn tạng bốn" cũng là tên phim.
    for phrase in part_phrases(title):
        if contains_phrase(plain_folded, phrase):
            return None, "plain_mention"

    for keyword in keyword_list:
        if keyword.startswith("#"):
            continue

        if _plain_mentions_name(plain, keyword):
            return None, "plain_mention"
    acronym = title_acronym(title)

    if acronym and contains_phrase(normalize_title(plain), acronym):
        return None, "plain_mention"

    if mentions_short_title(plain, movie, posted_at, other_titles, shared_names):
        return None, "plain_mention"

    if short_title_hashtag(content, movie, posted_at, other_titles, shared_names):
        return None, "film_hashtag"

    if part_hashtag(content, title):
        return None, "film_hashtag"
    mentioned_anywhere = mentions_film_manual(content, keyword_list, title) or mentions_short_title(
        content, movie, posted_at, other_titles, shared_names
    )

    if not mentioned_anywhere:
        if author_affinity:
            return None, "affinity"

        return NO_MENTION_REASON, None

    if film_specific_hashtag(content, movie, other_titles, shared_names):
        return None, "film_hashtag"

    if cast_name_mentioned(content, movie):
        return None, "cast"

    if plain_has_film_word(plain) or hashtag_has_film_word(content):
        return None, "film_word"

    if author_affinity:
        return None, "affinity"

    return HASHTAG_ONLY_REASON, None


def hashtag_only_reason(
    content: str | None,
    movie: dict | None,
    keywords: Iterable[str | None] = (),
    posted_at: object = None,
    author_affinity: bool = False,
    other_titles: Iterable[str | None] = (),
) -> str | None:
    """ "hashtag_only" / "no_mention" khi bài không đủ bằng chứng nói về phim, ngược lại None - xem mention_check."""

    return mention_check(content, movie, keywords, posted_at, author_affinity, other_titles)[0]


def before_campaign_reason(posted_at: object, movie: dict | None) -> str | None:
    """ "before_campaign" khi bài đăng sớm hơn ngày công chiếu hơn BEFORE_CAMPAIGN_DAYS ngày (bài cũ trùng hashtag). Thiếu
    ngày đăng hoặc ngày công chiếu thì None."""
    released = parse_day((movie or {}).get("released_at"))
    posted = parse_day(posted_at)

    if not released or not posted:
        return None

    if posted < released - timedelta(days=BEFORE_CAMPAIGN_DAYS):
        return BEFORE_CAMPAIGN_REASON

    return None


# 26/11/2026 - video YouTube chỉ trùng tên phim: phim bộ chia tập ("Nữ Binh Phong Hỏa - Tập 12", anime "[Việt sub]"), truyện
# audio, nhạc chế/remix/live stage, tiết mục văn nghệ trường. Không chặn "Provided to YouTube"/"Official MV": bài hát mang tên phim
# thường là nhạc phim. Đo trên 3.000 bài luật đã nâng thành
# "related": đây là phần lớn rác của các phim tên thông dụng (Nhất Quỷ Nhì Ma, Viên Đạn Cuối Cùng, Huyết Thống, EM...).
# Nhạc phim (OST) VẪN tính là bài phim (người vận hành, 26/11) - bài nhắc OST / nhạc phim / ra rạp thì không bị chặn.
_YOUTUBE_NOISE_RE = re.compile(
    r"\btap \d{1,3}\b|\bviet ?sub\b|\blive ?stage\b|\bremix\b|"
    r"\baudio\b|\bdoc truyen\b|\breview truyen\b|\bnghe truyen\b|\bchuong \d+|\btiet muc\b|\bvan nghe\b|"
    r"\bhoi thi\b|\bflashmob\b|\bdan vu\b|\bnhac che\b|\bthe masked singer\b|\bca si mat na\b|\btron bo\b"
)
_YOUTUBE_FILM_HINT_RE = re.compile(
    r"\bost\b|\bnhac phim\b|\bsoundtrack\b|\btheme song\b|\bmotion picture\b|\bhau truong\b|\bbts\b|\bbehind the scenes?\b|\bra mat phim\b|\btham do\b|\bpremiere\b|\bshowcase\b|\bcinetour\b|\bphim dien anh\b|\bchieu rap\b|\bra rap\b|\bkhoi chieu\b|\bcong chieu\b|\btrailer\b|\bteaser\b"
)


def youtube_noise_reason(content: str | None, platform: str | None) -> str | None:
    """Video YouTube có dấu hiệu phim bộ/nhạc/truyện/văn nghệ và không nhắc gì tới phim chiếu rạp hay OST: cụm khớp, hoặc
    None. Chỉ YouTube - ở TikTok/Threads các từ này (remix, audio...) hay đi cùng bài thật về phim."""

    if platform != "youtube":
        return None
    # Chỉ xét phần chữ: video thật về phim hay gắn hashtag rác (#remix #music #audio).
    text = normalize_title(re.sub(r"#\S+", " ", content or ""))

    if not text or _YOUTUBE_FILM_HINT_RE.search(text):
        return None
    match = _YOUTUBE_NOISE_RE.search(text)

    return match.group(0) if match else None


# Tên gốc một chữ phải dài từ chừng này ký tự mới dùng số phần làm tín hiệu riêng ("dune 3" được, "mai 2" không).
PART_BASE_MIN_SINGLE_WORD = 4

_NUMBER_WORD_TOKENS = frozenset(("mot", "hai", "ba", "bon", "nam", "sau", "bay", "tam", "chin", "muoi"))


# Từ chung chung không đủ làm "tên" trong từ khoá ("the movie", "review phim", "official trailer").
_GENERIC_KEYWORD_WORDS = frozenset(
    (
        "phim",
        "film",
        "movie",
        "the",
        "review",
        "trailer",
        "official",
        "teaser",
        "full",
        "hd",
        "vietsub",
        "xem",
        "rap",
        "cinema",
        "of",
        "a",
        "part",
        "phan",
    )
)

# Đuôi hashtag cho phép sau cụm viết liền: rỗng hoặc năm ("#avengersdoomsday2026"), không phải số khác ("#dune3000").
_TAG_YEAR_TAIL_RE = re.compile(r"(?:19|20)\d\d")

_TITLE_PIECE_SPLIT_RE = re.compile(r"\s*[:：]\s*|\s+[-–]\s+")


def _tag_has_phrase(tags: set[str], squashed: str) -> bool:
    """Có hashtag bắt đầu bằng cụm viết liền `squashed` và phần đuôi rỗng hoặc là năm."""

    for tag in tags:
        if not tag.startswith(squashed):
            continue
        tail = tag[len(squashed) :]

        if tail == "" or _TAG_YEAR_TAIL_RE.fullmatch(tail):
            return True

    return False


@lru_cache(maxsize=2048)
def _usable_part_phrases_cached(title: str) -> tuple[str, ...]:
    base = part_base(title)

    if not base:
        return ()

    # Tên gốc một chữ ngắn ("mai" của "Mai 2") quá dễ trùng câu thường ngày ("mai 2 giờ chiều", "mai phần 2 nhé").
    if len(base.split()) == 1 and len(base) < PART_BASE_MIN_SINGLE_WORD:
        return ()
    phrases: list[str] = []

    for phrase in part_phrases(title):
        tokens = phrase.split()

        if tokens[-1] in _NUMBER_WORD_TOKENS and tokens[-2] not in ("phan", "part"):
            continue
        phrases.append(phrase)

    return tuple(phrases)


def _usable_part_phrases(title: str | None) -> list[str]:
    """Các cách viết "tên gốc + số phần" đủ đặc trưng để làm tín hiệu riêng (đã bỏ dấu): bỏ dạng số bằng chữ đứng trần ("dune
    ba") vì dễ dính sang chữ kế bên trong tiếng Việt; giữ "dune 3", "dune phan 3", "dune part 3", "dune p3"... Tên gốc một
    chữ dưới PART_BASE_MIN_SINGLE_WORD ký tự thì không có cụm nào.

    Args:
        title: Tiêu đề của mục đang xử lý.
    """

    return list(_usable_part_phrases_cached(str(title or "")))


def _part_phrase_hit(text: str, tags: set[str], title: str | None) -> bool:
    for phrase in _usable_part_phrases(title):
        if contains_phrase(text, phrase):
            return True

        if _tag_has_phrase(tags, squash(phrase)):
            return True

    return False


def mentions_part_phrase(content: str | None, movie: dict | None) -> bool:
    """Bài nhắc "tên gốc + số phần" của phim ("dune 3", "dune part 3"), nguyên cụm, hoặc dạng viết liền trong hashtag (#dune3).

    Args:
        content: Nội dung bài.
        movie: Bản ghi phim đang xét.
    """
    text = normalize_title(content)

    if not text:
        return False

    return _part_phrase_hit(text, extract_hashtags(content), (movie or {}).get("title"))


def _has_vi_diacritics(text: str) -> bool:
    lowered = unicodedata.normalize("NFC", text).lower()

    return any(ch in _VI_CHARS for ch in lowered)


def _foreign_title_words(title: str) -> frozenset[str]:
    """Các chữ (đã bỏ dấu, không phải số) thuộc những phần tên phim KHÔNG có dấu tiếng Việt: "DUNE: HÀNH TINH CÁT" -> {"dune"}."""
    raw_pieces = [*_TITLE_PIECE_SPLIT_RE.split(title), *re.findall(r"[(（]([^)）]+)[)）]", title)]
    words: set[str] = set()

    for piece in raw_pieces:
        cleaned = re.sub(r"[(（][^)）]*[)）]", "", piece)

        if not cleaned.strip() or _has_vi_diacritics(cleaned):
            continue

        for word in normalize_title(cleaned).split():
            if not word.isdigit() and word not in _GENERIC_KEYWORD_WORDS:
                words.add(word)

    return frozenset(words)


@lru_cache(maxsize=2048)
def _distinct_phrases_cached(title: str, keywords: tuple[str, ...], other_titles: tuple[str, ...]) -> tuple[str, ...]:
    shared = franchise_shared_names(title, other_titles)
    title_words = _foreign_title_words(title)
    phrases: list[str] = []

    for raw in keywords:
        if "+" in raw or _has_vi_diacritics(raw):
            continue
        folded = normalize_title(raw)
        words = folded.split()

        if len(words) < 2 or folded in shared or folded in phrases:
            continue
        # Sau khi bỏ chữ chung chung, từ khoá phải còn một chữ của phần tên phim viết kiểu nước ngoài ("dune", "doomsday").
        meaningful = {word for word in words if word not in _GENERIC_KEYWORD_WORDS and not word.isdigit()}

        if not meaningful & title_words:
            continue

        # Từ khoá "tên một chữ ngắn + số" ("mai 2") cũng bị chặn như số phần của tên gốc ngắn.
        text_words = [word for word in words if not word.isdigit()]

        if len(text_words) == 1 and len(text_words[0]) < PART_BASE_MIN_SINGLE_WORD:
            continue

        # Từ khoá kèm năm ("mai 2024") là cụm thường ngày, không phải tên phim nước ngoài.
        if any(word.isdigit() and len(word) >= 4 for word in words):
            continue
        phrases.append(folded)

    return tuple(phrases)


def distinct_keyword_phrases(movie: dict | None, other_titles: Iterable[str | None] = ()) -> list[str]:
    """Các từ khoá của phim đủ đặc trưng để một mình làm tín hiệu (đã bỏ dấu): từ hai chữ trở lên, viết kiểu tên phim nước
    ngoài (KHÔNG có dấu tiếng Việt: "dune 3", "avengers doomsday"), còn chứa một chữ của phần tên phim không dấu sau khi bỏ chữ
    chung chung ("movie", "review"...), không phải phần tên dùng chung với phim khác trong loạt. Từ khoá hashtag một chữ
    ("#dune3") và từ khoá nối "+" không tính ở đây.

    Args:
        movie: Bản ghi phim đang xét.
        other_titles: Tên các phim đang theo dõi khác.
    """
    movie = movie or {}
    keywords = tuple(str(keyword) for keyword in movie.get("keywords") or () if keyword)
    others = tuple(str(title) for title in other_titles if title)

    return list(_distinct_phrases_cached(str(movie.get("title") or ""), keywords, others))


def mentions_distinct_keyword(content: str | None, movie: dict | None, other_titles: Iterable[str | None] = ()) -> bool:
    """Tín hiệu "distinct_keyword": bài nhắc nguyên cụm (hoặc dạng viết liền trong hashtag) một số phần của phim ("dune 3") hoặc
    một từ khoá đặc trưng của phim (xem distinct_keyword_phrases). Số phần so theo dạng đã bỏ dấu; từ khoá so trên chữ gốc KHÔNG
    bỏ dấu ("dia dao" không khớp "địa đạo"). Bên gọi tự loại phim "chặt" và phim tên mơ hồ.

    Args:
        content: Nội dung bài.
        movie: Bản ghi phim đang xét.
        other_titles: Tên các phim đang theo dõi khác.
    """
    text = normalize_title(content)

    if not text:
        return False
    tags = extract_hashtags(content)

    if _part_phrase_hit(text, tags, (movie or {}).get("title")):
        return True
    phrases = distinct_keyword_phrases(movie, other_titles)

    if not phrases:
        return False
    # Không bỏ dấu: chữ thường + NFC, tách chữ, nối bằng một dấu cách.
    raw_text = " ".join(re.findall(r"\w+", unicodedata.normalize("NFC", content or "").lower()))

    for phrase in phrases:
        if contains_phrase(raw_text, phrase):
            return True

        if _tag_has_phrase(tags, squash(phrase)):
            return True

    return False


def mentions_full_title_or_part(content: str | None, movie: dict | None) -> bool:
    """Bài có đủ tên phim hoặc "tên gốc + số phần" của phim - dùng để không ẩn vội bài mà bộ phân loại bảo not_related.

    Args:
        content: Nội dung bài.
        movie: Bản ghi phim đang xét.
    """

    if mentions_full_title(content, (movie or {}).get("title")):
        return True

    return mentions_part_phrase(content, movie)


def resolve_relevance(
    label: str | None,
    content: str | None,
    movie: dict,
    *,
    has_keyword: bool,
    strict: bool,
    confidence: float | None = None,
    full_title_rule: bool = True,
    posted_at: object = None,
    platform: str | None = None,
    other_titles: Iterable[str | None] = (),
) -> tuple[bool | None, str | None, str | None]:
    """Nhãn AI (related/uncertain hoặc None khi AI không kết luận - "not_related" do bên gọi xử lý trước)
    -> (ai_relevant, relevance_label, context). Dùng chung cho ingest consumer và
    scripts/jobs/relabel_post_relevance.py.

    "uncertain" (caption chỉ có hashtag, nội dung phim nằm trong video) hoặc không kết luận: tín hiệu phim
    trong bài quyết định thay. Có tín hiệu -> bài lên dashboard ("uncertain" được nâng thành "related", lý do
    trả ra ở context); không có -> vẫn lưu nhưng ẩn (ai_relevant False, nhãn "uncertain"). Phim "chặt" (strict:
    tên trùng cụm từ thông dụng) chỉ nhận tín hiệu mạnh, và kể cả bài AI gán "related" cũng phải có tín hiệu
    phim. ai_relevant None = chỉ kiểm tra từ khoá quyết định.

    """

    if youtube_noise_reason(content, platform):
        return False, "uncertain", None

    if label == "related":
        if strict and not has_film_context(content, movie):
            return False, "uncertain", None

        return True, label, None
    context = film_context_reason(
        content, movie, allow_title_hashtag=not strict, allow_names=not strict, other_titles=other_titles
    )

    if context:
        return True, "related" if label == "uncertain" else label, context

    # Phim có tên phụ sau ":" ("Mẹ Mìn: Giao Kèo Với Quỷ"): viết đầy đủ cả tên phụ không còn mơ hồ như tên ngắn "Mẹ Mìn".
    has_subtitle = ":" in str(movie.get("title") or "")

    if not strict and (full_title_rule or has_subtitle) and mentions_full_title(content, movie.get("title")):
        # Đủ tên phim dài (từ 3 chữ) là tín hiệu đủ mạnh (đo ~85% bài "uncertain" có đủ tên 3+ chữ thật sự
        # là về phim - "t vừa coi suất chiều Bóng Ma Nhà Hát", "spotlight của Út Lan 2..."); phim tên là cụm từ thông
        # dụng thì bên gọi truyền full_title_rule=False (settings.ambiguous_title_movie_slugs).
        return True, "related", "full_title"

    # Số phần / từ khoá kiểu tên phim nước ngoài ("dune 3", "avengers doomsday"): cụm đó đủ đặc trưng dù bài ngắn hoặc không
    # phải tiếng Việt. Phim "chặt" và phim tên mơ hồ không dùng tín hiệu này.
    if not strict and full_title_rule and mentions_distinct_keyword(content, movie, other_titles):
        return True, "related", "distinct_keyword"

    if not strict and full_title_rule and in_release_window(content, movie, posted_at):
        return True, "related", "release_window"

    if not strict and full_title_rule and mentions_short_title(content, movie, posted_at):
        return True, "related", "short_title"

    if not strict and not full_title_rule and mentions_full_title_with_intent(content, movie.get("title")):
        return True, "related", "full_title_intent"

    if has_keyword or label == "uncertain":
        return False, label or "uncertain", None

    return None, label, None


# Chế độ lọc thủ công (settings.relevance_rules_only)
# Bỏ hẳn AI ở bước lọc bài để ingest nhanh: bài liên quan = chứa tên phim (mọi dạng dấu/hoa thường/viết liền như
# #HoLinhTrangSi), tên viết tắt (HLTS) hoặc từ khoá của phim; phần chữ (đã bỏ hashtag/mention/link) dài mà không có
# dấu tiếng Việt nào thì coi là tiếng nước ngoài và loại thẳng. Hashtag-only ("#HoLinhTrangSi #fyp") không bị luật dấu
# loại - phần chữ của nó rỗng.


def _clearly_about(content: str | None, movie: dict, *, strict: bool, ambiguous: bool) -> bool:
    """Tín hiệu rõ ràng bài nói về ĐÚNG phim này: ngữ cảnh điện ảnh quanh tên phim / hashtag chỉ trỏ tới phim này
    (film_context_reason, không tính tên diễn viên), hoặc đủ tên phim dài (mentions_full_title) khi tên không phải cụm từ
    thông dụng. Phim "chặt" không nhận hashtag tên phim."""

    if film_context_reason(content, movie, allow_title_hashtag=not strict, allow_names=False):
        return True

    return not strict and not ambiguous and mentions_full_title(content, movie.get("title"))


def find_film(
    content: str | None,
    movies: Iterable[dict],
    posted_at: object = None,
    *,
    exclude_movie_id: str | None = None,
    strict: bool = False,
    strict_slugs: Iterable[str] = (),
    ambiguous_slugs: Iterable[str] = (),
) -> dict | None:
    """Phim đang theo dõi mà bài nói tới, bỏ qua `exclude_movie_id`. Nhiều phim khớp thì lấy phim tên dài nhất (cụ thể
    nhất). `movies`: [{"id", "title", "slug", "keywords": [...], ...}] (ingest tracked_movies).

    strict=False (bài trang nguồn chung - trang rạp, trang review): tên phim hoặc một từ khoá của phim
    (mentions_keyword_or_title), không có thì tên rút gọn quanh ngày công chiếu khi đúng một phim khớp.
    strict=True (chuyển bài tìm bằng từ khoá phim khác sang phim này): chỉ khi có tín hiệu rõ (_clearly_about) - từ khoá
    của phim có cả hashtag chung chung, và tên ngắn ("Mẹ Mìn", "Người Được Chọn") trùng cụm từ thường ngày, nên khớp lỏng
    gán truyện đời thường hay bài phim khác vào phim (chạy thử 13/11/2026 trên bản sao lưu đợt xoá).

    Returns:
        Bản ghi đã xử lý hoặc `None` khi không tạo được kết quả.
    """

    if not content:
        return None
    candidates = [m for m in movies if m.get("keywords") and m.get("id") != exclude_movie_id]

    if strict:
        strict_set, ambiguous_set = set(strict_slugs), set(ambiguous_slugs)
        matches = [
            m
            for m in candidates
            if _clearly_about(content, m, strict=m.get("slug") in strict_set, ambiguous=m.get("slug") in ambiguous_set)
        ]
    else:
        matches = [m for m in candidates if mentions_keyword_or_title(content, m["keywords"], m.get("title"))]

        if not matches:
            short = [m for m in candidates if mentions_short_title(content, m, posted_at)]
            matches = short if len(short) == 1 else []

    return max(matches, key=lambda m: len(str(m.get("title") or ""))) if matches else None


def title_acronym(title: str | None) -> str | None:
    """Chữ đầu các từ của tên phim, khi tên có từ ba chữ trở lên ("Hộ Linh Tráng Sĩ" -> "hlts"). Tên ngắn hơn thì
    viết tắt quá dễ trùng nên không dùng.

    Args:
        title: Tiêu đề của mục đang xử lý.
    """
    words = normalize_title(title).split()

    return "".join(word[0] for word in words) if len(words) >= 3 else None


def mentions_film_manual(content: str | None, keywords: Iterable[str | None], title: str | None) -> bool:
    """mentions_keyword_or_title, cộng thêm tên viết tắt đứng thành một từ riêng hoặc hashtag ("HLTS", "#HLTS")."""

    if mentions_keyword_or_title(content, keywords, title):
        return True
    acronym = title_acronym(title)

    return bool(acronym) and contains_phrase(normalize_title(content), acronym)

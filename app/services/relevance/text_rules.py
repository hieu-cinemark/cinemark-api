"""Chuẩn hoá chữ và nhận diện ngôn ngữ cho luật liên quan: bỏ dấu, tách từ, bài tiếng nước ngoài, bài không dấu."""

from __future__ import annotations

import re
import unicodedata
from functools import lru_cache

from py3langid.langid import MODEL_FILE, LanguageIdentifier

from app.core.text import contains_compact, words_contain_compact  # noqa: F401  (re-export cho các luật liên quan)

# Hashtag, mention, URL và nhãn dán dạng "[Nhãn dán]" / "[Sticker]" không phải lời nói nên không tính vào ngôn ngữ.
_STRIP_RE = re.compile(r"(?:#|@)\S+|https?://\S+|www\.\S+|\[[^\]]{1,40}\]")

_WORD_RE = re.compile(r"[^\W\d_]+", re.UNICODE)

# Mọi chữ có dấu kiểu Việt (kể cả á é í ó ú à è ò ã õ â ê ô ý vốn cũng có trong tiếng Tây Ban Nha / Bồ Đào Nha / Pháp). Dùng để
# biết bài có gõ dấu hay không (no_diacritics_reason, so khớp tên phim), KHÔNG dùng để kết luận là tiếng Việt.
_VI_CHARS = frozenset("ăâđêôơưàáảãạằắẳẵặầấẩẫậèéẻẽẹềếểễệìíỉĩịòóỏõọồốổỗộờớởỡợùúủũụừứửữựỳýỷỹỵ")

# Chữ chỉ tiếng Việt có (không gồm á é í ó ú à è ì ò ù ã õ â ê ô ý): có một chữ là đủ kết luận tiếng Việt.
_VI_ONLY_CHARS = frozenset("ăđơưảạằắẳẵặầấẩẫậẻẽẹềếểễệỉĩịỏọồốổỗộờớởỡợủũụừứửữựỳỷỹỵ")

# Từ tiếng Việt không dấu phổ biến, không phải từ thông dụng của tiếng Anh/Tây Ban Nha/Indonesia/Tagalog.
_VI_PLAIN_WORDS = frozenset(
    """
    khong ko k hok hong kh cua nhung nguoi duoc dc voi nhieu rat minh roi nha nhe oi qua xem phim hay dep vui buon lam
    gi j sao nay thi cung dang chua luon tui toi mng mn moi ve rap coi thay biet ban bn ae ad em anh chi ae chu oke ok
    vay z v the nao di dii tren duoi trong ngoai cho voi den toi het lai chuyen chieu suat ve xinh yeu thuong ghet so
    ma kinh di khoc cuoi hai vl vcl vkl dm dcm cl ntn nma nhg mik mk bik bt dt nt ib cmt rv hihi hehe haha kkk ngay
    mai hom qua nam thang tuan sau truoc gio phut luc nao dau day do kia ay ne nek nhi nho nghe noi biet hieu muon can
    phai nen vi neu thi la cai con nhung may bao nhieu tien ve gia hon nua thoi xong ruoi chiu duoc nhat nhi tuyet voi
    hoat hinh cuc dinh choc dung sai that su qua troi oi gioi uoi chet met ngu an uong choi di ve
    ghe khi
    """.split()  # noqa: SIM905 - danh sách dài, giữ dạng chuỗi cho dễ đối chiếu với luật đã đo
)

# Từ trùng với tiếng nước ngoài: đứng một mình thì không phải bằng chứng tiếng Việt.
_AMBIGUOUS_WORDS = frozenset(
    [
        "the",
        "an",
        "do",
        "may",
        "la",
        "con",
        "ma",
        "so",
        "di",
        "ban",
        "nam",
        "mai",
        "sau",
        "lai",
        "chi",
        "anh",
        "em",
        "da",
        "v",
        "k",
        "j",
        "z",
        "ok",
        "oke",
        "haha",
        "hihi",
        "hehe",
        "kkk",
        "day",
        "ay",
        "ne",
        "cho",
        "ve",
        "hai",
        "vi",
        "den",
        "tien",
        "gia",
        "san",
        "toi",
        "nho",
        "nhi",
        "luc",
        "dau",
        "kia",
        "dang",
        "can",
        "nen",
        "neu",
        "cai",
        "bao",
        "hon",
        "nua",
        "dung",
        "that",
        "su",
        "met",
        "ngu",
        "uong",
        "choi",
        "linh",
    ]
)

_VI_STRONG_PLAIN_WORDS = _VI_PLAIN_WORDS - _AMBIGUOUS_WORDS

# Từ Việt không dấu mạnh nhưng cũng hay gặp trong tiếng khác: một mình nó không chứng minh được gì. Chỉ tính là tín hiệu
# tiếng Việt khi phần chữ còn đạt tỉ lệ âm tiết Việt (từ mạnh không trùng và chữ chỉ tiếng Việt có thì tự đủ để giữ).
# Chọn theo tần suất đo được trên bài của phim nước ngoài (28/12/2026: mô tả YouTube dài lọt vì một chữ "DC", "ad", "não").
_COLLISION_WORDS = frozenset(
    [
        # Viết tắt trong tiếng Anh / mạng xã hội: DC Comics, advertisement, "inspired by", direct message, "dt:" (dance
        # tag), After Effects, Mortal Kombat.
        "dc",
        "ad",
        "ib",
        "dm",
        "dt",
        "ae",
        "mk",
        # Tiếng Anh (rat, rap, nay), Hồng Kông (hong).
        "rat",
        "rap",
        "nay",
        "hong",
        # Bồ Đào Nha (não, são, sai, oi) và Tây Ban Nha (hay, tren, "bn" = bien).
        "nao",
        "sao",
        "sai",
        "oi",
        "hay",
        "tren",
        "bn",
        # Pháp.
        "moi",
        "roi",
        "choc",
        # Ý.
        "voi",
        "noi",
        "qua",
        "buon",
        "coi",
        # Tagalog / Indonesia / Malaysia (ko, tuan), Hindi (thi), Hà Lan (het).
        "ko",
        "tuan",
        "thi",
        "het",
    ]
)

# Văn bản từ 300 chữ (mô tả YouTube dài) dễ tình cờ có một từ giống tiếng Việt: luật phim nước ngoài đòi từ 2 từ Việt mạnh
# khác nhau, không trùng tiếng khác.
_FOREIGN_FILM_LONG_LETTERS = 300
_FOREIGN_FILM_LONG_MIN_WORDS = 2

# Số chữ cái tối thiểu để tin tag ngôn ngữ của nền tảng (và để chạy py3langid cho việc đó).
_MIN_PLATFORM_LETTERS = 8

# Xác suất py3langid tối thiểu (khi trùng với tag nền tảng) để tin tag mà loại văn bản.
_MIN_PLATFORM_PROB = 0.5

# Số chữ cái tối thiểu để kết luận ngôn ngữ (đếm sau khi bỏ hashtag, mention, URL, nhãn dán); ngắn hơn thì giữ.
_MIN_LETTERS = 20

# Xác suất (norm_probs) py3langid tối thiểu để loại một văn bản là tiếng nước ngoài.
_MIN_LANGID_PROB = 0.80

# Chữ tiếng Việt dùng chung với ngôn ngữ khác: có chúng thì chưa đủ để giữ hay loại.
_VI_SHARED_CHARS = _VI_CHARS - _VI_ONLY_CHARS

# Các ngôn ngữ Roman hay dùng chung dấu với tiếng Việt, và xác suất py3langid tối thiểu để loại văn bản có dấu dùng chung.
_ROMANCE_LANGS = frozenset(["es", "pt", "fr", "it", "ca", "gl"])
_MIN_ROMANCE_PROB = 0.5

# Âm tiết tiếng Việt đã bỏ dấu: phụ âm đầu (có thể không có) + cụm nguyên âm + phụ âm cuối (có thể không có). Âm cuối
# i, y, o, u đã nằm sẵn trong cụm nguyên âm. Cụm dài đứng trước để khớp trọn cụm.
_VI_ONSETS = "ngh|ch|gh|gi|kh|ng|nh|ph|qu|th|tr|b|c|d|g|h|k|l|m|n|p|r|s|t|v|x"
# Phụ âm đầu kiểu teen (dzui, fai, jo, wa, zui). "fue" bị loại riêng: f thay cho ph, tiếng Việt không có "phuê", còn đây là
# từ tiếng Tây Ban Nha rất hay gặp.
_VI_TEEN_ONSETS = "dz|f(?!ue)|j|w|z"
_VI_RIME = (
    r"(?:ieu|yeu|oai|oay|oeo|uai|uay|uao|ueo|uoi|uou|uya|uye|uyu"
    r"|ai|ao|au|ay|eo|eu|ia|ie|iu|oa|oe|oi|oo|ua|ue|ui|uo|uu|uy|ye"
    r"|a|e|i|o|u|y)"
    r"(?:ch|ng|nh|c|m|n|p|t)?"
)
_VI_SYLLABLE_RE = re.compile(rf"(?:{_VI_TEEN_ONSETS}|{_VI_ONSETS})?{_VI_RIME}")
# Vần dùng cho hashtag, chặt hơn _VI_RIME: nguyên âm mở không nhận phụ âm cuối, mỗi vần chỉ nhận âm cuối đúng chính tả.
_VI_HASHTAG_RIME = (
    r"(?:ieu|yeu|oai|oay|oeo|uai|uay|uao|ueo|uoi|uou|uya|uyu|ai|ao|au|ay|eo|eu|ia|iu|oi|ui|uu|ue|y"
    r"|(?:a|oa|e|oe)(?:ch|ng|nh|c|m|n|p|t)?"
    r"|i(?:ch|nh|m|n|p|t)?"
    r"|o(?:ng|c|m|n|p|t)?"
    r"|oo(?:ng|c)"
    r"|u(?:ng|c|m|n|p|t)?"
    r"|uy(?:ch|nh|n|t)?"
    r"|(?:ie|ye|uye|uo)(?:ng|c|m|n|p|t)"
    r"|ua(?:ng|c|n|t)?)"
)
# Dùng cho hashtag: không nhận phụ âm đầu kiểu teen, vì chúng làm hashtag tiếng nước ngoài dễ tách được hơn. Nhóm 1 là phụ
# âm đầu, nhóm 2 là vần.
_VI_HASHTAG_SYLLABLE_RE = re.compile(rf"({_VI_ONSETS})?({_VI_HASHTAG_RIME})")

# Hashtag được coi là tiếng Việt viết liền ("#quytuvuotgiau", "#AnMangXemHoanHao") khi tách được hết thành âm tiết từ 2 chữ
# và có từ 3 âm tiết dài từ 3 chữ. Chặt như vậy vì hashtag tiếng Latinh rất dễ tách ("#pelicula", "#captainamerica"): đo
# 28/12/2026, luật "từ 3 âm tiết bất kỳ" giữ lại 310 bài phim nước ngoài đã loại, luật này giữ lại 8. Thêm luật chính tả
# chặt hơn (_is_vi_hashtag_syllable) và phải có ít nhất một âm tiết từ 4 chữ trong cả hashtag (đo 28/12/2026: cả 58/58 bài
# YouTube Avengers nước ngoài bị lọt nay bị loại, số bài tiếng Việt bị loại nhầm không đổi: 2/3.886).
_VI_HASHTAG_MIN_LONG_SYLLABLES = 3
_VI_SYLLABLE_MIN_LETTERS = 2
_VI_SYLLABLE_LONG_LETTERS = 3
_VI_HASHTAG_REQUIRED_SYLLABLE_LETTERS = 4
_VI_SYLLABLE_MAX_LETTERS = 7

# Mặt cười kiểu Việt từ 2 dấu ngoặc trở lên ("=))", ":)))"); một dấu ("=)", ":)") thì tiếng nào cũng dùng.
_VI_EMOTICON_RE = re.compile(r"[=:]\){2,}")

# Tỉ lệ âm tiết tiếng Việt tối thiểu để coi văn bản không dấu là tiếng Việt, không loại vì no_vietnamese_signal.
_MIN_VI_SYLLABLE_SHARE = 0.5

# Dấu hiệu người Việt trong hashtag viết liền không dấu ("#xuhuong #phimhay"): hashtag nào chứa một chuỗi này thì giữ.
_VI_HASHTAG_MARKERS = (
    "xuhuong",
    "phimhay",
    "reviewphim",
    "phimchieurap",
    "phimmoi",
    "rapphim",
    "xemphim",
    "longtieng",
    "vietsub",
    "thuyetminh",
    "giaitri",
    "vietnam",
    "saigon",
    "hanoi",
    "cgv",
    "lottecinema",
    "bhd",
    "betacinemas",
    "cinestar",
    "galaxycinema",
)

# Ngưỡng chữ cái của no_diacritics_reason (bài không dấu).
_NO_DIACRITICS_MIN_LETTERS = 12

_IDENTIFIER = LanguageIdentifier.from_model_file(MODEL_FILE, norm_probs=True)


def _body(text: str | None) -> str:
    # NFKC đưa Unicode trang trí ("𝐞𝐛𝐞́", chữ full-width) về chữ thường + dấu kết hợp, rồi
    # NFC ghép lại dấu tiếng Việt để _VI_ONLY_CHARS khớp được.
    folded = unicodedata.normalize("NFC", unicodedata.normalize("NFKC", text or ""))

    return _STRIP_RE.sub(" ", folded)


def _is_latin(ch: str) -> bool:
    return "LATIN" in unicodedata.name(ch, "")


def _ascii_fold(word: str) -> str:
    """Bỏ dấu một từ (đ -> d) và viết thường: "được" -> "duoc"."""
    plain = word.replace("đ", "d").replace("Đ", "D")

    return unicodedata.normalize("NFD", plain).encode("ascii", "ignore").decode().lower()


def _is_vi_syllable(word: str) -> bool:
    """Từ (đã bỏ dấu, viết thường) có đúng cấu trúc một âm tiết tiếng Việt không ("nguyen" có, "galaxy" không)."""

    return _VI_SYLLABLE_RE.fullmatch(word) is not None


def _vi_syllable_share(words: list[str]) -> float:
    """Tỉ lệ từ là âm tiết tiếng Việt, chỉ tính các từ từ 2 chữ cái. Không có từ nào như vậy thì là 0.

    Args:
        words: Các từ đã bỏ dấu, viết thường.
    """
    total = 0
    valid = 0

    for word in words:
        if len(word) < 2:
            continue

        total += 1

        if _is_vi_syllable(word):
            valid += 1

    if total == 0:
        return 0.0

    return valid / total


def _split_hashtag(tag: str) -> list[str]:
    """Cắt hashtag tại chữ số, dấu gạch dưới và chỗ chữ thường chuyển sang chữ hoa ("AnMang_2" -> "An", "Mang")."""
    parts: list[str] = []
    current = ""

    for ch in tag:
        if not ch.isalpha():
            parts.append(current)
            current = ""
            continue

        if ch.isupper() and current and current[-1].islower():
            parts.append(current)
            current = ""

        current += ch

    parts.append(current)

    return [part for part in parts if part]


def _is_vi_hashtag_syllable(part: str) -> bool:
    """Chuỗi (đã bỏ dấu, viết thường) có phải một âm tiết đúng chính tả tiếng Việt không, dùng riêng cho hashtag.

    Args:
        part: Chuỗi chữ cần kiểm tra.
    """
    match = _VI_HASHTAG_SYLLABLE_RE.fullmatch(part)

    if match is None:
        return False

    onset = match.group(1) or ""
    rime = match.group(2)
    is_front = rime[0] in "eiy"

    # Trước e, i, y phải viết "nghe", "ghe", không viết "nge", "ge" (trừ vần bắt đầu bằng "ia", như "gia").
    if onset in ("ng", "g") and is_front and not rime.startswith("ia"):
        return False

    if onset in ("ngh", "gh") and not is_front:
        return False

    if onset == "c" and is_front:
        return False

    if onset == "k" and not is_front:
        return False

    # "iên" không đứng một mình, phải viết "yên".
    if rime.startswith("ie") and not onset:
        return False

    if rime.startswith("ye") and onset not in ("", "qu"):
        return False

    # Vần "y" đứng một mình chỉ đi sau một số phụ âm đầu.
    if rime == "y":
        return onset in ("", "h", "k", "l", "m", "s", "t", "v", "qu")

    return True


def _count_long_syllables(word: str) -> tuple[int, bool] | None:
    """Tách hết `word` thành âm tiết tiếng Việt từ 2 chữ, trả về (số âm tiết dài từ 3 chữ, có âm tiết từ 4 chữ hay không);
    None khi không tách được. Trong các cách tách, ưu tiên cách có âm tiết từ 4 chữ, rồi đến nhiều âm tiết dài nhất.

    Args:
        word: Chuỗi chữ đã bỏ dấu, viết thường.
    """
    # Mỗi phần tử là (có âm tiết từ 4 chữ, số âm tiết dài) để so sánh tuple đúng thứ tự ưu tiên.
    best: list[tuple[bool, int] | None] = [None] * (len(word) + 1)
    best[0] = (False, 0)

    for start in range(len(word)):
        current = best[start]

        if current is None:
            continue

        last = min(len(word), start + _VI_SYLLABLE_MAX_LETTERS)

        for end in range(start + _VI_SYLLABLE_MIN_LETTERS, last + 1):
            if not _is_vi_hashtag_syllable(word[start:end]):
                continue

            has_required, long_count = current

            if end - start >= _VI_SYLLABLE_LONG_LETTERS:
                long_count += 1

            if end - start >= _VI_HASHTAG_REQUIRED_SYLLABLE_LETTERS:
                has_required = True

            candidate = (has_required, long_count)
            previous = best[end]

            if previous is None or candidate > previous:
                best[end] = candidate

    result = best[len(word)]

    if result is None:
        return None

    has_required, long_count = result

    return long_count, has_required


def _is_vi_hashtag(tag: str) -> bool:
    """Hashtag (không kèm dấu #, còn nguyên hoa thường) có phải cụm tiếng Việt viết liền không.

    Args:
        tag: Nội dung hashtag.
    """
    long_syllables = 0
    has_required_syllable = False

    for part in _split_hashtag(tag):
        folded = _ascii_fold(part)

        # Bỏ dấu mà mất chữ tức là có chữ không Latinh (Thái, Hàn...).
        if len(folded) != len(part):
            return False

        counted = _count_long_syllables(folded)

        if counted is None:
            return False

        long_count, has_required = counted
        long_syllables += long_count

        if has_required:
            has_required_syllable = True

    return has_required_syllable and long_syllables >= _VI_HASHTAG_MIN_LONG_SYLLABLES


def _has_vi_hashtag_or_emoticon(text: str | None) -> bool:
    """Văn bản gốc có hashtag tiếng Việt viết liền hoặc mặt cười kiểu Việt ("=))") không. Phần chữ phần lớn không phải chữ
    Latinh (Thái, Telugu...) thì không tính: người nước ngoài cũng gắn hashtag tên phim Việt.

    Args:
        text: Văn bản nguyên gốc, kể cả hashtag.
    """
    normalized = unicodedata.normalize("NFC", unicodedata.normalize("NFKC", text or ""))

    letters = [ch for ch in _body(text) if ch.isalpha()]
    non_latin = sum(1 for ch in letters if not _is_latin(ch))

    if letters and non_latin / len(letters) >= 0.5:
        return False

    if _VI_EMOTICON_RE.search(normalized):
        return True

    for tag in re.findall(r"#(\w+)", normalized):
        if _is_vi_hashtag(tag):
            return True

    return False


def _strong_vi_words(words: list[str]) -> tuple[set[str], bool]:
    """Tách các từ Việt mạnh của văn bản: (các từ khác nhau không trùng tiếng khác, có từ trùng tiếng khác hay không).

    Args:
        words: Các từ đã bỏ dấu, viết thường.
    """
    clear_words: set[str] = set()
    has_collision = False

    for word in words:
        if word in _COLLISION_WORDS:
            has_collision = True
        elif word in _VI_STRONG_PLAIN_WORDS:
            clear_words.add(word)

    return clear_words, has_collision


def foreign_language_reason(text: str | None, text_language: str | None = None) -> str | None:
    """Một chuỗi lý do ngắn khi văn bản rõ ràng không phải tiếng Việt, ngược lại là None (tiếng Việt có hoặc không dấu, Việt
    trộn tên phim tiếng Anh, hoặc không đủ chữ để kết luận). Luật bảo thủ, đã đo gần như không loại nhầm tiếng Việt.

    Thứ tự: có chữ chỉ tiếng Việt có, hashtag tiếng Việt viết liền (_is_vi_hashtag) hoặc mặt cười "=))" -> giữ; tag ngôn ngữ nền tảng khác vi/un chỉ loại khi không có từ Việt không dấu, từ 8 chữ và
    py3langid ĐỒNG Ý với tag (cùng ngôn ngữ) với xác suất từ 0,5; dưới 20 chữ -> giữ; có từ Việt không dấu mạnh -> giữ (từ trùng tiếng khác trong
    _COLLISION_WORDS chỉ tính khi từ một nửa số từ là âm tiết tiếng Việt); trên nửa
    là chữ không Latinh (Thái, Hàn...) -> loại; dưới một nửa số từ là âm tiết tiếng Việt -> loại (no_vietnamese_signal),
    riêng văn bản có dấu dùng chung (â ê ô à á...) chỉ loại khi py3langid ra ngôn ngữ Roman (es, pt, fr, it, ca, gl) với xác
    suất từ 0,5; còn lại theo py3langid (khác vi với xác suất từ 0,80).

    Đánh đổi có chủ ý: văn bản nước ngoài dưới 20 chữ, hoặc nhiều từ giống âm tiết tiếng Việt ("no", "me", "que") mà py3langid
    không chắc, được giữ lại để luật liên quan / AI phía sau xử lý. Ngược lại câu tiếng Anh từ 20 chữ của người Việt không có
    tín hiệu tiếng Việt thì bị loại (đo được khoảng 0,06% số dòng của phim Việt, 3/5.109).

    Args:
        text: Văn bản bài hoặc bình luận.
        text_language: Mã ngôn ngữ do nền tảng gắn (TikTok desc_language / comment_language), nếu có.
    """
    body = _body(text)
    lowered = body.lower()

    if any(ch in _VI_ONLY_CHARS for ch in lowered):
        return None

    # Xét trên văn bản gốc vì `body` đã bỏ hashtag. Đặt trước cả tag ngôn ngữ nền tảng: bài hashtag + lời nhạc tiếng Anh
    # thường bị gắn tag "en".
    if _has_vi_hashtag_or_emoticon(text):
        return None

    letters = [ch for ch in body if ch.isalpha()]
    words = [_ascii_fold(w) for w in _WORD_RE.findall(lowered)]
    has_vi_word = False

    for word in words:
        if word in _VI_PLAIN_WORDS:
            has_vi_word = True

    # Tiếng Việt gõ không dấu mà không trúng danh sách từ vẫn gồm toàn âm tiết tiếng Việt.
    looks_vietnamese = _vi_syllable_share(words) >= _MIN_VI_SYLLABLE_SHARE
    clear_words, has_collision = _strong_vi_words(words)
    has_strong_vi_word = bool(clear_words) or (has_collision and looks_vietnamese)

    lang = (text_language or "").strip().lower()
    platform_foreign = bool(lang) and lang not in ("vi", "un", "und")
    detected: str | None = None
    prob = 0.0
    needs_langid = len(letters) >= _MIN_LETTERS or (platform_foreign and len(letters) >= _MIN_PLATFORM_LETTERS)

    # Chỉ chạy py3langid khi cần: có tag nền tảng lạ (từ 8 chữ) hoặc văn bản đủ dài để kết luận (từ 20 chữ).
    if needs_langid:
        try:
            detected, prob = _IDENTIFIER.classify(body.strip())
        except Exception:  # noqa: BLE001 - nhận diện lỗi thì giữ bài, không làm hỏng ingest
            return None

    # Tag ngôn ngữ của nền tảng hay sai trên câu Việt ngắn, nên chỉ là tín hiệu phụ: loại chỉ khi không có từ Việt không dấu nào
    # (kể cả từ nhập nhằng), đủ 8 chữ và py3langid đồng ý với tag với xác suất từ 0,5. Không đồng ý thì xét tiếp theo luật thường.
    if platform_foreign and not has_vi_word and detected == lang and prob >= _MIN_PLATFORM_PROB:
        return f"platform_language={lang}"

    if len(letters) < _MIN_LETTERS:
        return None

    if has_strong_vi_word:
        return None
    non_latin = sum(1 for ch in letters if not _is_latin(ch))

    if non_latin / len(letters) >= 0.5:
        return "non_latin_script"

    # Tới đây văn bản đã từ 20 chữ và không có từ Việt mạnh nào. Từ một chữ cái, nhập nhằng ("the", "la", "k" trong "4K")
    # hoặc trùng tiếng khác ("DC", "ad") không được tính là tín hiệu tiếng Việt.
    if not looks_vietnamese:
        if not any(ch in _VI_SHARED_CHARS for ch in lowered):
            return "no_vietnamese_signal"

        # Tới đây văn bản đã đủ 20 chữ nên py3langid đã chạy ở trên.
        if detected in _ROMANCE_LANGS and prob >= _MIN_ROMANCE_PROB:
            return "no_vietnamese_signal"

    if detected != "vi" and prob >= _MIN_LANGID_PROB:
        return f"langid={detected}"

    return None


def foreign_film_reason(text: str | None, text_language: str | None = None) -> str | None:
    """Luật chặt cho bài của phim nước ngoài (movies.origin = 'foreign') trên youtube, tiktok, threads: chỉ giữ khi có
    bằng chứng tiếng Việt, ngược lại trả "foreign_film_no_vietnamese_signal".

    Cần luật riêng vì tiêu đề tiếng Anh/Tây Ban Nha/Bồ Đào Nha toàn tên riêng nên py3langid chỉ cho xác suất 0,13-0,57, dưới
    ngưỡng 0,80 của foreign_language_reason. Đo trên YouTube của Angry Birds 3: 1.441 bài được giữ, chỉ 107 bài có tín hiệu
    tiếng Việt.

    Giữ khi: có chữ chỉ tiếng Việt có; hoặc có hashtag tiếng Việt viết liền (_is_vi_hashtag) hay mặt cười "=))"; hoặc có
    hashtag chứa dấu hiệu người Việt (_VI_HASHTAG_MARKERS); hoặc nền tảng gắn
    tag "vi"; hoặc có từ Việt không dấu mạnh:
    - văn bản dưới 300 chữ: một từ không trùng tiếng khác, hoặc một từ trùng (_COLLISION_WORDS) kèm từ một nửa số từ (không
      tính hashtag) là âm tiết tiếng Việt;
    - văn bản từ 300 chữ: từ 2 từ khác nhau, không trùng tiếng khác.
    Văn bản rỗng cũng loại.

    Args:
        text: Văn bản bài (nguyên gốc, kể cả hashtag).
        text_language: Mã ngôn ngữ do nền tảng gắn, nếu có.
    """
    normalized = unicodedata.normalize("NFC", unicodedata.normalize("NFKC", text or ""))
    lowered = normalized.lower()

    if any(ch in _VI_ONLY_CHARS for ch in lowered):
        return None

    if _has_vi_hashtag_or_emoticon(text):
        return None

    words = [_ascii_fold(word) for word in _WORD_RE.findall(lowered)]
    clear_words, has_collision = _strong_vi_words(words)
    letters = sum(1 for ch in lowered if ch.isalpha())

    if letters >= _FOREIGN_FILM_LONG_LETTERS:
        if len(clear_words) >= _FOREIGN_FILM_LONG_MIN_WORDS:
            return None
    else:
        if clear_words:
            return None

        if has_collision:
            body_words = [_ascii_fold(word) for word in _WORD_RE.findall(_body(text).lower())]

            if _vi_syllable_share(body_words) >= _MIN_VI_SYLLABLE_SHARE:
                return None

    for tag in extract_hashtags(normalized):
        for marker in _VI_HASHTAG_MARKERS:
            if marker in tag:
                return None

    if (text_language or "").strip().lower() == "vi":
        return None

    return "foreign_film_no_vietnamese_signal"


def normalize_title(value: str | None) -> str:
    """Dạng không phân biệt dấu/hoa thường/dấu câu ("Án Mạng Karaoke" -> "an mang
    karaoke"), với đ chuyển thành d."""
    stripped = "".join(
        ch for ch in unicodedata.normalize("NFD", (value or "").lower()) if unicodedata.category(ch) != "Mn"
    )

    return re.sub(r"[^a-z0-9]+", " ", stripped.replace("đ", "d")).strip()


def contains_phrase(haystack: str, phrase: str) -> bool:
    return bool(phrase) and f" {phrase} " in f" {haystack} "


def squash(value: str) -> str:
    return value.replace(" ", "")


# Số đếm 1-10 viết bằng chữ (có dấu, chữ thường). Tên phim hay ghi "Thứ Ba" còn bài đăng viết "thứ 3" (và ngược lại).
_NUMBER_WORDS: dict[str, int] = {
    "một": 1,
    "mốt": 1,
    "hai": 2,
    "ba": 3,
    "bốn": 4,
    "tư": 4,
    "năm": 5,
    "sáu": 6,
    "bảy": 7,
    "tám": 8,
    "chín": 9,
    "mười": 10,
}


def _words_of_number(number: int) -> list[str]:
    """Các cách viết bằng chữ của một số 1-10 ("4" -> "bốn", "tư")."""
    words: list[str] = []

    for word, value in _NUMBER_WORDS.items():
        if value == number:
            words.append(word)

    return words


@lru_cache(maxsize=4096)
def _number_variants_cached(name: str) -> tuple[str, ...]:
    """Các dạng của `name` khi đổi MỘT từ chỉ số 1-10 sang cách viết khác: chữ -> chữ số ("Thứ Ba" -> "thứ 3"), chữ số -> chữ
    ("Thứ 3" -> "thứ ba"). Trả về chuỗi chữ thường, giữ dấu, các từ cách nhau một dấu cách (đã bỏ dấu câu); không gồm chính
    `name`. Chỉ đổi các từ là số 1-10 nên số lượng dạng luôn nhỏ; tên không có số thì trả danh sách rỗng."""
    text = unicodedata.normalize("NFC", name).lower()
    tokens = re.findall(r"\w+", text)
    variants: list[str] = []

    for index, token in enumerate(tokens):
        replacements: list[str] = []

        if token in _NUMBER_WORDS:
            replacements.append(str(_NUMBER_WORDS[token]))
        elif token.isdigit() and not token.startswith("0") and 1 <= int(token) <= 10:
            replacements.extend(_words_of_number(int(token)))

        for replacement in replacements:
            swapped = [*tokens[:index], replacement, *tokens[index + 1 :]]
            variant = " ".join(swapped)

            if variant not in variants:
                variants.append(variant)

    return tuple(variants)


def number_variants(name: str | None) -> list[str]:
    """Xem _number_variants_cached (kết quả được nhớ theo tên, trả về bản sao danh sách)."""

    return list(_number_variants_cached(name or ""))


def extract_hashtags(content: str | None) -> set[str]:
    """Các hashtag của bài ở dạng bỏ dấu, viết liền ("#TrạiBuônNgười" -> "traibuonnguoi")."""
    raw = unicodedata.normalize("NFC", content or "")

    return {squash(normalize_title(tag)) for tag in re.findall(r"#(\w+)", raw)} - {""}


def no_diacritics_reason(text: str | None) -> str | None:
    """ "no_diacritics" khi phần chữ của bài đủ dài (_NO_DIACRITICS_MIN_LETTERS) mà không có một chữ có dấu tiếng Việt nào.

    Args:
        text: Văn bản đầu vào.
    """
    body = _body(text).lower()

    if any(ch in _VI_CHARS for ch in body):
        return None
    letters = sum(1 for ch in body if ch.isalpha())

    if letters >= _NO_DIACRITICS_MIN_LETTERS:
        return "no_diacritics"

    return None

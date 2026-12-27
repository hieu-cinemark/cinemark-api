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

# Số chữ cái tối thiểu để tin tag ngôn ngữ của nền tảng (và để chạy py3langid cho việc đó).
_MIN_PLATFORM_LETTERS = 8

# Xác suất py3langid tối thiểu (khi trùng với tag nền tảng) để tin tag mà loại văn bản.
_MIN_PLATFORM_PROB = 0.5

# Số chữ cái tối thiểu để kết luận ngôn ngữ (đếm sau khi bỏ hashtag, mention, URL, nhãn dán); ngắn hơn thì giữ.
_MIN_LETTERS = 20

# Xác suất (norm_probs) py3langid tối thiểu để loại một văn bản là tiếng nước ngoài.
_MIN_LANGID_PROB = 0.80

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


def foreign_language_reason(text: str | None, text_language: str | None = None) -> str | None:
    """Một chuỗi lý do ngắn khi văn bản rõ ràng không phải tiếng Việt, ngược lại là None (tiếng Việt có hoặc không dấu, Việt
    trộn tên phim tiếng Anh, hoặc không đủ chữ để kết luận). Luật bảo thủ, đã đo gần như không loại nhầm tiếng Việt.

    Thứ tự: có chữ chỉ tiếng Việt có -> giữ; tag ngôn ngữ nền tảng khác vi/un chỉ loại khi không có từ Việt không dấu, từ 8 chữ và
    py3langid ĐỒNG Ý với tag (cùng ngôn ngữ) với xác suất từ 0,5; dưới 20 chữ -> giữ; có từ Việt không dấu mạnh -> giữ; trên nửa
    là chữ không Latinh (Thái, Hàn...) -> loại; còn lại theo py3langid (khác vi với xác suất từ 0,80).

    Đánh đổi có chủ ý: ưu tiên giữ nhiều dữ liệu hơn là loại sạch. Văn bản nước ngoài ngắn hoặc py3langid không chắc (ví dụ
    "que no ocurra eso por favor", câu Indonesia xác suất 0,75, hashtag kèm tag lạ) được giữ lại, để luật liên quan / AI phía sau
    xử lý.

    Args:
        text: Văn bản bài hoặc bình luận.
        text_language: Mã ngôn ngữ do nền tảng gắn (TikTok desc_language / comment_language), nếu có.
    """
    body = _body(text)
    lowered = body.lower()

    if any(ch in _VI_ONLY_CHARS for ch in lowered):
        return None

    letters = [ch for ch in body if ch.isalpha()]
    words = [_ascii_fold(w) for w in _WORD_RE.findall(lowered)]
    has_vi_word = False
    has_strong_vi_word = False

    for word in words:
        if word in _VI_PLAIN_WORDS:
            has_vi_word = True

        if word in _VI_STRONG_PLAIN_WORDS:
            has_strong_vi_word = True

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

    if detected != "vi" and prob >= _MIN_LANGID_PROB:
        return f"langid={detected}"

    return None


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

"""Review Angles: kiểm tra câu trả lời AI và các hàm thuần dùng khi gom góc.

Câu trả lời chỉ được nhận khi mọi dẫn chứng là đoạn nguyên văn của caption, postId có trong lô và mỗi bài thuộc
tối đa hai góc.
"""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any

from app.ai.domain.aspects import REVIEW_ASPECTS
from app.ai.prompts.posts.review_angles import STANCES
from app.core.text import fold_vietnamese


def stance_of(value: Any) -> str | None:
    """'khen' | 'che' | 'trung_tinh', hoặc None khi model trả giá trị lạ / thiếu (trang tính là chưa rõ)."""
    text = str(value or "").strip().lower().replace(" ", "_")
    aliases = {"chê": "che", "trung_tính": "trung_tinh", "neutral": "trung_tinh", "positive": "khen", "negative": "che"}
    text = aliases.get(text, text)

    return text if text in STANCES else None


def fold(value: str) -> str:
    text = fold_vietnamese(value)

    return " ".join(text.split())


def verbatim_quote(quote: str, caption: str) -> str | None:
    """Đoạn nguyên văn của caption ứng với quote, hoặc None. Model hay gộp khoảng trắng / xuống dòng hoặc đổi nháy cong
    thành nháy thẳng - khi đó trả đúng đoạn trong caption (để tô sáng khớp) thay vì loại."""

    if quote in caption:
        return quote
    words = quote.split()

    if not words:
        return None
    quote_class = "\"“”'‘’"

    def token(word: str) -> str:
        """Mẫu regex của một từ, trong đó mọi loại nháy khớp với nhau. Trả về chuỗi regex."""
        pieces = []

        for character in word:
            if character in quote_class:
                pieces.append(f"[{re.escape(quote_class)}]")
            else:
                pieces.append(re.escape(character))

        return "".join(pieces)

    pattern = r"\s+".join(token(word) for word in words)
    match = re.search(pattern, caption)

    if match is None:
        return None

    return match.group(0)


def _find_catalog_angle(angle_id: Any, aspect: str, name: str, catalog: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Góc đã có trong catalog mà câu trả lời AI nhắc tới: khớp id (cùng khía cạnh), không thì khớp tên (đã fold) cùng khía
    cạnh. id lạ (model bịa) hoặc id của góc khác khía cạnh thì coi như góc mới. Trả về góc trong catalog hoặc None."""

    if isinstance(angle_id, str) and angle_id:
        for catalog_angle in catalog:
            if catalog_angle["id"] == angle_id and catalog_angle["aspect"] == aspect:
                return catalog_angle

    for catalog_angle in catalog:
        if catalog_angle["aspect"] == aspect and fold(catalog_angle["name"]) == fold(name):
            return catalog_angle

    return None


def _parse_evidence(
    evidence: list[Any], by_id: dict[str, dict[str, Any]], key: str, assignments: dict[str, set[str]]
) -> list[dict[str, Any]]:
    """Dẫn chứng hợp lệ của một góc: postId có trong lô và chưa dùng cho góc này, trích dẫn là đoạn nguyên văn caption dài
    8-500 ký tự, mỗi bài tối đa 2 góc (theo `assignments`, cập nhật tại chỗ). Trả về list {postId, quote, stance}."""
    seen: set[str] = set()
    refs = []

    for ref in evidence:
        if not isinstance(ref, dict):
            continue
        post_id, quote = ref.get("postId"), ref.get("quote")

        if not isinstance(post_id, str) or post_id not in by_id or post_id in seen:
            continue

        if not isinstance(quote, str):
            continue
        quote = verbatim_quote(quote.strip(), by_id[post_id]["caption"])

        if quote is None or len(quote.strip()) < 8 or len(quote) > 500:
            continue
        used = assignments.setdefault(post_id, set())

        if key not in used and len(used) >= 2:
            continue
        used.add(key)
        seen.add(post_id)
        refs.append({"postId": post_id, "quote": quote, "stance": stance_of(ref.get("stance"))})

    return refs


def _parse_angle(
    item: Any, by_id: dict[str, dict[str, Any]], catalog: list[dict[str, Any]], assignments: dict[str, set[str]]
) -> dict[str, Any] | None:
    """Một góc hợp lệ từ một mục câu trả lời AI, hoặc None khi mục sai (thiếu tên, sai khía cạnh, không có dẫn chứng hợp lệ).
    `assignments` được cập nhật tại chỗ chỉ khi mục qua được các kiểm tra tên / khía cạnh / dẫn chứng dạng list."""

    if not isinstance(item, dict):
        return None
    name, description, aspect, evidence = (
        item.get("name"),
        item.get("description"),
        item.get("aspect"),
        item.get("evidence"),
    )

    if not isinstance(name, str) or not name.strip():
        return None

    if not isinstance(aspect, str) or aspect not in REVIEW_ASPECTS:
        return None

    if not isinstance(evidence, list):
        return None

    if isinstance(description, str) and description.strip():
        description = description.strip()
    else:
        description = name.strip()

    existing = _find_catalog_angle(item.get("id"), aspect, name, catalog)

    if existing:
        key = existing["id"]
    else:
        key = f"{aspect}|{fold(name)}"
    refs = _parse_evidence(evidence, by_id, key, assignments)

    if not refs:
        return None

    if existing:
        angle_out_id = existing["id"]
        angle_out_name = existing["name"]
    else:
        angle_out_id = None
        angle_out_name = name.strip()[:150]

    return {
        "id": angle_out_id,
        "name": angle_out_name,
        "description": description.strip()[:1000],
        "aspect": aspect,
        "evidence": refs,
    }


def parse_batch(raw: Any, posts: list[dict[str, Any]], catalog: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Phần hợp lệ của câu trả lời AI, hoặc None khi không đọc được (không phải JSON đúng dạng).

    Dẫn chứng phải là đoạn nguyên văn caption, postId có trong lô, mỗi bài tối đa 2 góc. Từ 16/11/2026 phần sai bị BỎ RIÊNG
    (dẫn chứng sai, góc sai khía cạnh / thiếu tên, bài thứ 3 trở đi của một bài) thay vì từ chối cả lô - trước đó một
    trích dẫn lệch là cả 24 bài bị đọc lại, sau 3 lần thì bị bỏ qua."""

    if not isinstance(raw, dict):
        return None
    summary, items = raw.get("summary"), raw.get("angles")

    if not isinstance(items, list):
        return None
    by_id = {post["id"]: post for post in posts}
    assignments: dict[str, set[str]] = {}
    angles = []

    for item in items[:16]:
        angle = _parse_angle(item, by_id, catalog, assignments)

        if angle is not None:
            angles.append(angle)

    if isinstance(summary, str):
        summary_text = summary.strip()[:2400]
    else:
        summary_text = ""

    return {"summary": summary_text, "angles": angles}


def has_text(content: str | None) -> bool:
    """Caption có chữ thật không (bỏ link, hashtag, @tên rồi cần ít nhất 2 chữ cái liền nhau). Trả về True/False.

    Returns:
        `True` khi điều kiện được thoả mãn, `False` trong trường hợp còn lại.
    """
    stripped = re.sub(r"https?://\S+|#\w+|@[\w.]+", " ", content or "")

    return bool(re.search(r"[^\W\d_]{2}", stripped))


def js_json(value: Any) -> str:
    """JSON.stringify của JS cho dict/chuỗi thường - để id góc băm giống bản TS."""

    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def angle_id_of(aspect: str, name: str) -> str:
    """Id góc nhìn ổn định theo (khía cạnh, tên đã fold): 24 ký tự đầu của sha256, giống bản TS. Trả về chuỗi."""

    return hashlib.sha256(js_json({"aspect": aspect, "name": fold(name)}).encode()).hexdigest()[:24]


# dọn góc cũ (script dọn một lần đã xoá, xem lịch sử git)


def _union_refs(members: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Dẫn chứng của các góc được gộp, bỏ trùng theo id bài (giữ thứ tự gặp đầu tiên)."""
    refs: list[dict[str, Any]] = []
    seen: set[str] = set()

    for member in members:
        for ref in member["refs"]:
            if ref["id"] not in seen:
                seen.add(ref["id"])
                refs.append(ref)

    return refs


def _text_or_default(value: Any, limit: int, default: Any) -> Any:
    """Chuỗi AI trả (đã strip, cắt còn `limit` ký tự) khi không rỗng, ngược lại giá trị mặc định."""

    if isinstance(value, str) and value.strip():
        return value.strip()[:limit]

    return default


def _merge_group(
    group: Any,
    by_id: dict[str, dict[str, Any]],
    used: set[str],
    merged: dict[str, dict[str, Any]],
    absorbed: set[str],
) -> None:
    """Gộp một nhóm AI trả: cập nhật `used` (id đã dùng), `merged` (id giữ lại -> góc sau gộp) và `absorbed` (id bị gộp mất)
    tại chỗ. Nhóm sai dạng hoặc có dưới 2 id hợp lệ thì không gộp."""

    if not isinstance(group, dict) or not isinstance(group.get("ids"), list):
        return
    ids = []

    for angle_id in dict.fromkeys(group["ids"]):
        if isinstance(angle_id, str) and angle_id in by_id and angle_id not in used:
            ids.append(angle_id)

    if len(ids) < 2:
        used.update(ids)
        return
    used.update(ids)
    members = []

    for angle_id in ids:
        members.append(by_id[angle_id])

    members.sort(key=lambda angle: -len(angle["refs"]))
    keep = members[0]
    refs = _union_refs(members)
    new_name = _text_or_default(group.get("name"), 150, keep.get("name"))
    new_description = _text_or_default(group.get("description"), 1000, keep.get("description", ""))
    merged[keep["id"]] = {
        **keep,
        "name": new_name,
        "description": new_description,
        "refs": refs,
    }

    for member in members[1:]:
        absorbed.add(member["id"])


def merge_groups(angles: list[dict[str, Any]], aspect: str, raw: Any) -> list[dict[str, Any]] | None:
    """Danh sách góc mới sau khi gộp các góc của `aspect` theo nhóm AI trả, hoặc None khi câu trả lời không dùng được.

    Nhóm giữ id của góc nhiều dẫn chứng nhất (link/bộ nhớ đệm trỏ tới id đó vẫn đúng), tên/mô tả theo AI; dẫn chứng gộp,
    bỏ trùng theo bài. Id AI bỏ sót giữ nguyên là góc riêng; id lạ hoặc id nằm ở hai nhóm bị bỏ qua. Góc khía cạnh khác
    không đổi, thứ tự giữ như cũ."""

    if not isinstance(raw, dict) or not isinstance(raw.get("groups"), list):
        return None
    by_id = {}

    for angle in angles:
        if angle["aspect"] == aspect:
            by_id[angle["id"]] = angle
    used: set[str] = set()
    merged: dict[str, dict[str, Any]] = {}  # id góc giữ lại -> góc sau gộp
    absorbed: set[str] = set()

    for group in raw["groups"]:
        _merge_group(group, by_id, used, merged, absorbed)

    if not merged:
        return None

    result = []

    for angle in angles:
        if angle["id"] not in absorbed:
            result.append(merged.get(angle["id"], angle))

    return result


def parse_stances(raw: Any, count: int) -> dict[int, str]:
    """{i: stance} hợp lệ từ câu trả lời gắn stance (mục thiếu / lạ bị bỏ, lần chạy sau thử lại)."""

    if not isinstance(raw, dict) or not isinstance(raw.get("stances"), list):
        return {}
    result: dict[int, str] = {}

    for item in raw["stances"]:
        if isinstance(item, dict) and isinstance(item.get("i"), int) and 0 <= item["i"] < count:
            stance = stance_of(item.get("stance"))
            if stance:
                result[item["i"]] = stance

    return result

"""Mô hình phân loại tầng tác giả (owned / pro / media / outsider) - phần dùng chung cho xuất dữ liệu, train và gắn nhãn (18/11/2026).

Module này chỉ dùng numpy / scipy / scikit-learn, không import gì khác của app: script train chạy bằng môi trường ML riêng
(`scripts/ml/author_tier_train.py`) cũng import được, và model lưu bằng joblib tham chiếu đúng `app.ml.author_tier.Featurizer`
nên nạp lại được ở cinemark-api (`scripts/jobs/author_tier_label.py`). Đổi đặc trưng ở đây thì phải train lại model.

Đặc trưng của một tác giả tính từ MỌI bài của họ trong bảng posts (author_features) - train và gắn nhãn dùng đúng cùng một hàm.
"""

from __future__ import annotations

import math
import statistics
from collections import Counter
from datetime import date
from pathlib import Path
from typing import Any

import numpy as np
from scipy.sparse import csr_matrix, hstack
from sklearn.feature_extraction.text import TfidfVectorizer

from app.core.constants import ALL_PLATFORMS as PLATFORMS
from app.core.constants import AUTHOR_TIERS as TIERS
from app.core.constants import TIER_ALIASES
from app.core.time import vn_day_key

NUMERIC = ("n_posts", "n_relevant", "n_movies", "n_keywords", "likes_med", "replies_med", "views_med", "followers")
# Tín hiệu tác giả trong raw_json (lưu từ 18/11/2026, app/repositories/d1/posts/post_raw.RAW_JSON_KEEP): tỷ lệ bài có cờ.
SIGNALS = ("author_verified", "author_is_business", "author_is_seller", "is_ad", "is_branded")
MAX_CAPTIONS = 8
MODEL_SOURCE = "local:author_tier"


def normalize_tier(raw: Any) -> str | None:
    """Chuẩn hoá tên tầng (chữ thường, đổi bí danh như fan -> outsider). Trả về tầng hợp lệ, hoặc None nếu không thuộc TIERS.

    Args:
        raw: Giá trị thô từ nguồn dữ liệu.
    """
    text = str(raw or "").strip().lower()
    tier = TIER_ALIASES.get(text, text)

    if tier in TIERS:
        return tier

    return None


def _truthy(value: Any) -> bool:
    """Giá trị cờ lưu trong raw_json có nghĩa là "có" không (True, 1, "1", "true", "True"). Trả về True/False."""

    return value in (True, 1, "1", "true", "True")


def _median(values: list[float]) -> float | None:
    """Trung vị của danh sách số. Trả về None khi danh sách rỗng."""

    if not values:
        return None

    return float(statistics.median(values))


def _median_of_field(posts: list[dict[str, Any]], field: str) -> float | None:
    """Trung vị của một trường số (like_count, reply_count...) trên các bài có giá trị. Trả về None nếu không bài nào có."""
    values = []

    for post in posts:
        if post.get(field) is not None:
            values.append(float(post[field]))

    return _median(values)


def _pick_captions(ordered_posts: list[dict[str, Any]]) -> list[str]:
    """Tối đa MAX_CAPTIONS caption khác nhau (đã gộp khoảng trắng) từ các bài theo thứ tự đưa vào. Trả về list chuỗi."""
    captions: list[str] = []

    for post in ordered_posts:
        text = " ".join(str(post.get("content") or "").split())

        if text and text not in captions:
            captions.append(text)

        if len(captions) >= MAX_CAPTIONS:
            break

    return captions


def _signal_shares(posts: list[dict[str, Any]]) -> dict[str, float | None]:
    """Với mỗi tín hiệu trong SIGNALS: tỷ lệ bài có cờ bật trên các bài có ghi nhận tín hiệu đó, hoặc None nếu không bài
    nào có. Trả về dict tín hiệu -> tỷ lệ."""
    shares: dict[str, float | None] = {}

    for signal in SIGNALS:
        known = []

        for post in posts:
            if post.get(signal) is not None:
                known.append(post)

        if not known:
            shares[signal] = None
            continue
        truthy_count = 0

        for post in known:
            if _truthy(post.get(signal)):
                truthy_count += 1
        shares[signal] = truthy_count / len(known)

    return shares


def _split_relevant(posts: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Tách các bài liên quan (nhãn rỗng hoặc related) khỏi các bài còn lại. Trả về (relevant, others), giữ thứ tự gốc."""
    relevant = []
    others = []

    for post in posts:
        if post.get("relevance_label") in (None, "", "related"):
            relevant.append(post)
        else:
            others.append(post)

    return relevant, others


def _scan_posts(posts: list[dict[str, Any]]) -> dict[str, Any]:
    """Một lượt qua các bài của tác giả: đếm tên/chữ ký, gom số follower, ngày đăng, id phim và id từ khoá. Dùng chung cho
    author_features. Trả về dict names, signatures, follower_values, dates (đã sắp xếp), movie_ids, keyword_ids."""
    names: Counter[str] = Counter()
    signatures: Counter[str] = Counter()
    follower_values = []
    dates = []
    movie_ids = set()
    keyword_ids = set()

    for post in posts:
        names[str(post.get("author_name") or post.get("author") or "").strip()] += 1
        signatures[str(post.get("author_signature") or "").strip()] += 1

        if str(post.get("raw_followers") or "").isdigit():
            follower_values.append(float(post["raw_followers"]))

        if post.get("posted_at"):
            try:
                dates.append(vn_day_key(str(post["posted_at"])))
            except ValueError:
                dates.append(str(post["posted_at"])[:10])

        if post.get("movie_id"):
            movie_ids.add(post.get("movie_id"))

        if post.get("keyword_id"):
            keyword_ids.add(post.get("keyword_id"))
    names.pop("", None)
    signatures.pop("", None)
    dates.sort()

    return {
        "names": names,
        "signatures": signatures,
        "follower_values": follower_values,
        "dates": dates,
        "movie_ids": movie_ids,
        "keyword_ids": keyword_ids,
    }


def _most_common_or(counter: Counter[str], default: str) -> str:
    """Giá trị xuất hiện nhiều nhất của counter, hoặc `default` khi counter rỗng."""

    if counter:
        return counter.most_common(1)[0][0]

    return default


def _pick_followers(profile: dict[str, Any], follower_values: list[float]) -> Any:
    """Số follower: ưu tiên của hồ sơ kênh, không có thì lấy số lớn nhất đọc được từ các bài, không có nữa thì None."""
    followers = profile.get("followers")

    if followers:
        return followers

    if follower_values:
        return max(follower_values)

    return None


def author_features(
    platform: str, handle: str, posts: list[dict[str, Any]], profile: dict[str, Any] | None = None
) -> dict[str, Any]:
    """Một dòng đặc trưng từ các bài của tác giả. Mỗi bài cần: author, author_name, raw_followers, content, movie_id, keyword_id,
    like_count, reply_count, view_count, posted_at, relevance_label, và các khoá SIGNALS / author_signature nếu có."""
    profile = profile or {}
    relevant, others = _split_relevant(posts)
    captions = _pick_captions(relevant + others)
    scan = _scan_posts(posts)

    first_at = None
    last_at = None

    if scan["dates"]:
        first_at = scan["dates"][0]
        last_at = scan["dates"][-1]

    row: dict[str, Any] = {
        "platform": platform,
        "handle": handle,
        "name": _most_common_or(scan["names"], handle),
        "signature": _most_common_or(scan["signatures"], ""),
        "captions": captions,
        "n_posts": len(posts),
        "n_relevant": len(relevant),
        "n_movies": len(scan["movie_ids"]),
        "n_keywords": len(scan["keyword_ids"]),
        "likes_med": _median_of_field(posts, "like_count"),
        "replies_med": _median_of_field(posts, "reply_count"),
        "views_med": _median_of_field(posts, "view_count"),
        "followers": _pick_followers(profile, scan["follower_values"]),
        "niche": profile.get("niche"),
        "first_at": first_at,
        "last_at": last_at,
    }
    row.update(_signal_shares(posts))

    return row


def name_text(row: dict[str, Any]) -> str:
    """Chuỗi chữ thường gộp handle + tên + bio của tác giả, đưa vào TF-IDF ký tự. Trả về chuỗi.

    Args:
        row: Một bản ghi nguồn.
    """

    return f"{row['handle']} {row.get('name') or ''} {row.get('signature') or ''}".lower()


def caption_text(row: dict[str, Any]) -> str:
    """Chuỗi chữ thường gộp các caption mẫu của tác giả, đưa vào TF-IDF từ. Trả về chuỗi.

    Args:
        row: Một bản ghi nguồn.
    """

    return " \n ".join(row.get("captions") or []).lower()


def numeric_features(rows: list[dict[str, Any]], niches: list[str]) -> csr_matrix:
    """Ma trận đặc trưng số của các tác giả: log của các số đo, cờ thiếu followers, độ dài hoạt động, tỉ lệ phim/bài, tỉ lệ
    từng tín hiệu (kèm cờ thiếu), one-hot nền tảng và niche. Trả về csr_matrix float32, mỗi dòng một tác giả."""
    all_values = []

    for row in rows:
        values = []

        for name in NUMERIC:
            values.append(math.log1p(max(0.0, float(row.get(name) or 0))))

        if row.get("followers") in (None, "", 0):
            values.append(1.0)
        else:
            values.append(0.0)

        try:
            span = (date.fromisoformat(row["last_at"]) - date.fromisoformat(row["first_at"])).days
        except TypeError, ValueError, KeyError:
            span = 0
        values.append(math.log1p(max(0, span)))
        post_count = max(1, int(row.get("n_posts") or 1))
        values.append(float(row.get("n_movies") or 0) / post_count)  # trang tổng hợp: mỗi bài một phim khác

        for signal in SIGNALS:
            share = row.get(signal)
            values.append(float(share or 0.0))
            if share is None:
                values.append(1.0)
            else:
                values.append(0.0)

        for platform in PLATFORMS:
            if row.get("platform") == platform:
                values.append(1.0)
            else:
                values.append(0.0)

        for niche in niches:
            if (row.get("niche") or "") == niche:
                values.append(1.0)
            else:
                values.append(0.0)
        all_values.append(values)

    return csr_matrix(np.asarray(all_values, dtype=np.float32))


class Featurizer:
    """TF-IDF ký tự (handle + tên + bio), TF-IDF từ (caption) và số liệu tác giả."""

    def __init__(self) -> None:
        """Khởi tạo `Featurizer`."""
        self.names = TfidfVectorizer(
            analyzer="char_wb", ngram_range=(2, 4), min_df=3, max_features=60000, sublinear_tf=True
        )
        self.captions = TfidfVectorizer(ngram_range=(1, 2), min_df=3, max_features=120000, sublinear_tf=True)
        self.niches: list[str] = []

    def fit(self, rows: list[dict[str, Any]]) -> Featurizer:
        """Tính các tham số cần dùng khi chuyển dữ liệu tác giả thành đặc trưng.

        Args:
            rows: Danh sách bản ghi nguồn.
        """
        self.names.fit(self._name_texts(rows))
        self.captions.fit(self._caption_texts(rows))
        counts: Counter[str] = Counter()

        for row in rows:
            if row.get("niche"):
                counts[row.get("niche")] += 1
        self.niches = []

        for niche, count in counts.most_common():
            if count >= 20:
                self.niches.append(niche)

        return self

    @staticmethod
    def _name_texts(rows: list[dict[str, Any]]) -> list[str]:
        """Danh sách name_text của các dòng. Trả về list chuỗi.

        Args:
            rows: Danh sách bản ghi nguồn.
        """

        return [name_text(row) for row in rows]

    @staticmethod
    def _caption_texts(rows: list[dict[str, Any]]) -> list[str]:
        """Danh sách caption_text của các dòng. Trả về list chuỗi.

        Args:
            rows: Danh sách bản ghi nguồn.
        """

        return [caption_text(row) for row in rows]

    def transform(self, rows: list[dict[str, Any]]) -> csr_matrix:
        """Chuyển dữ liệu tác giả sang vector đặc trưng của mô hình.

        Args:
            rows: Danh sách bản ghi nguồn.
        """
        return hstack(
            [
                self.names.transform(self._name_texts(rows)),
                self.captions.transform(self._caption_texts(rows)),
                numeric_features(rows, self.niches) * 0.5,
            ]
        ).tocsr()


def load_bundle(path: Path) -> dict[str, Any]:
    """Nạp bundle model (model + featurizer) đã lưu bằng joblib. Trả về dict bundle."""
    import joblib

    return joblib.load(path)


def predict(bundle: dict[str, Any], rows: list[dict[str, Any]]) -> list[tuple[str, float]]:
    """(tầng, xác suất) cho từng dòng đặc trưng."""

    if not rows:
        return []
    proba = bundle["model"].predict_proba(bundle["featurizer"].transform(rows))
    classes = list(bundle["model"].classes_)
    best = proba.argmax(axis=1)
    # str(): classes_ là mảng numpy - np.str_ hiện lẫn vào log và giá trị ghi D1.
    predictions = []

    for row_index, class_index in enumerate(best):
        predictions.append((str(classes[class_index]), float(proba[row_index, class_index])))

    return predictions


def confident(predictions: list[tuple[str, float]], threshold: float) -> list[int]:
    """Chỉ số các dự đoán đủ tự tin để tự áp nhãn."""
    indexes = []

    for index, (_tier, probability) in enumerate(predictions):
        if probability >= threshold:
            indexes.append(index)

    return indexes

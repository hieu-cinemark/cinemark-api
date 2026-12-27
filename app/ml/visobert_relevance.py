"""Model độ liên quan của bài viết chạy tại chỗ (ViSoBERT fine-tune: related / not_related).

Đầu vào là cặp (ngữ cảnh phim giàu - xem film_text, nội dung bài). Chạy trước AI trong bước phân loại độ liên quan: kết quả đủ chắc
thì lấy luôn (~20 ms/bài trên CPU), còn lại mới gọi AI.
"""

from __future__ import annotations

import asyncio
import json
import re
import threading
from datetime import date
from pathlib import Path
from typing import Any

from app.core.config import settings
from app.core.logging import get_logger

logger = get_logger(__name__)

_MAX_TOKENS = 192  # đủ chứa tên phim + đạo diễn/diễn viên + nội dung bài
_CONTENT_CHARS = 600
_MAX_CAST_NAMES = 6
_MAX_ALIASES = 6
_MAX_DAYS = 400
_SEQUEL_RE = re.compile(r"(?:\s|^)(\d{1,2}|ii|iii|iv)(?:\s*[:(]|$)", re.IGNORECASE)
_SEQUEL_WORD_RE = re.compile(r"phần\s+(\d+|hai|ba|bốn)", re.IGNORECASE)
_ROOT = Path(__file__).resolve().parents[2]

_model: Any = None
_failed = False
_lock = threading.Lock()


def _model_dir() -> Path:
    path = Path(settings.visobert_relevance_model_dir)

    return path if path.is_absolute() else _ROOT / path


class _Classifier:
    def __init__(self, model_dir: Path) -> None:
        """Khởi tạo `_Classifier`."""
        import torch
        from transformers import AutoModelForSequenceClassification, PreTrainedTokenizerFast

        self._torch = torch
        self.device = "cuda" if torch.cuda.is_available() else "mps" if torch.backends.mps.is_available() else "cpu"
        self.tokenizer = PreTrainedTokenizerFast.from_pretrained(str(model_dir))
        self.model = AutoModelForSequenceClassification.from_pretrained(str(model_dir)).to(self.device).eval()
        self.id2label = {int(k): v for k, v in self.model.config.id2label.items()}
        self._infer_lock = threading.Lock()

    def predict(self, films: list[str], texts: list[str]) -> list[tuple[str, float]]:
        """Dự đoán độ liên quan của bài viết với phim bằng ViSoBERT."""
        torch = self._torch
        with self._infer_lock, torch.inference_mode():
            enc = self.tokenizer(
                films, texts, padding=True, truncation="only_second", max_length=_MAX_TOKENS, return_tensors="pt"
            ).to(self.device)
            probs = torch.softmax(self.model(**enc).logits.float(), dim=-1).cpu()
            conf, label = probs.max(dim=-1)

        return [(self.id2label[lab], round(c, 4)) for c, lab in zip(conf.tolist(), label.tolist(), strict=True)]


def _get() -> _Classifier | None:
    global _model, _failed

    if _model is not None or _failed or not settings.visobert_relevance_enabled:
        return _model
    with _lock:
        if _model is None and not _failed:
            model_dir = _model_dir()
            try:
                if not (model_dir / "model.safetensors").exists():
                    raise FileNotFoundError(str(model_dir))
                _model = _Classifier(model_dir)
                logger.info("visobert_relevance_loaded", model_dir=str(model_dir), device=_model.device)
            except Exception as exc:  # noqa: BLE001 - thiếu torch/model: mọi bài đi thẳng sang AI
                _failed = True
                logger.warning("visobert_relevance_unavailable", model_dir=str(model_dir), error=exc)

    return _model


def _parse_cast_names(raw_cast: Any) -> list[str]:
    """Trích tối đa `_MAX_CAST_NAMES` tên diễn viên gọn từ JSON list hoặc chuỗi phân tách."""

    if not raw_cast:
        return []
    names: list[str] = []

    if isinstance(raw_cast, str):
        stripped = raw_cast.strip()

        parsed_list = False

        if stripped.startswith("["):
            try:
                parsed = json.loads(stripped)
            except json.JSONDecodeError:
                parsed = None

            # JSON list (kể cả rỗng) thì dùng luôn, KHÔNG tách regex: "[]" mà tách regex sẽ ra tên "[]".
            if isinstance(parsed, list):
                parsed_list = True
                names = [str(item).strip() for item in parsed if str(item).strip()]

        if not parsed_list:
            names = [part.strip() for part in re.split(r"[,;/|&\n]", stripped) if part.strip()]
    elif isinstance(raw_cast, (list, tuple)):
        names = [str(item).strip() for item in raw_cast if str(item).strip()]

    unique: list[str] = []

    for name in names:
        if name not in unique:
            unique.append(name)

        if len(unique) >= _MAX_CAST_NAMES:
            break

    return unique


def sequel_number(title: str) -> str | None:
    """Số phần của phim trong tên ("Chị Chị Em Em 3" -> "3", "Dune: Phần hai" -> "hai"), None khi tên không có số phần."""
    match = _SEQUEL_RE.search(title.strip())

    if match:
        return match.group(1)
    match = _SEQUEL_WORD_RE.search(title)

    if match:
        return match.group(1)

    return None


def _alias_keywords(title: str, keyword: str | None, movie_keywords: Any) -> list[str]:
    """Từ khoá của bài + các từ khoá đang bật của phim: bỏ trùng (không phân biệt hoa thường), bỏ tên phim, tối đa `_MAX_ALIASES`."""
    candidates: list[Any] = [keyword]

    if isinstance(movie_keywords, (list, tuple)):
        candidates.extend(movie_keywords)
    aliases: list[str] = []
    seen: set[str] = set()

    for item in candidates:
        text = str(item or "").strip()
        lowered = text.lower()

        if not text:
            continue

        if lowered == title.lower():
            continue

        if lowered in seen:
            continue
        seen.add(lowered)
        aliases.append(text)

    return aliases[:_MAX_ALIASES]


def _days_from_release(posted_at: Any, released_at: str) -> int | None:
    """Số ngày từ ngày khởi chiếu tới ngày đăng bài, kẹp trong ±400; None khi thiếu hoặc sai định dạng ngày."""

    try:
        delta = (date.fromisoformat(str(posted_at)[:10]) - date.fromisoformat(released_at[:10])).days
    except ValueError:  # str(...) không gây TypeError; ngày sai định dạng (kể cả "None") là ValueError
        return None

    return max(-_MAX_DAYS, min(_MAX_DAYS, delta))


def film_text(movie: dict[str, Any], keyword: str | None, posted_at: Any = None) -> str:
    """Chuỗi ngữ cảnh phim dùng CHUNG khi huấn luyện và suy luận ViSoBERT (một hàm duy nhất, đổi ở đây là đổi cả hai):
    `Phim: tên | phần N | từ khoá: ... | đạo diễn: ... | diễn viên: ... | khởi chiếu: YYYY-MM-DD | bài đăng N ngày trước/sau khởi chiếu`.

    Ngày khởi chiếu chỉ lấy từ `released_at`. Thiếu `released_at` thì bỏ cả hai phần ngày; thiếu hoặc sai `posted_at` thì chỉ bỏ
    phần "bài đăng N ngày...". Từ khoá phim lấy từ `movie["keywords"]` (đã nạp sẵn cùng danh sách phim, không truy vấn thêm).
    """
    title = str(movie.get("title") or "").strip()
    parts: list[str] = ["Phim: " + title]
    sequel = sequel_number(title)

    if sequel:
        parts.append("phần " + sequel)
    aliases = _alias_keywords(title, keyword, movie.get("keywords"))

    if aliases:
        parts.append("từ khoá: " + ", ".join(aliases))
    director = str(movie.get("director") or "").strip()

    if director:
        parts.append("đạo diễn: " + director)
    cast_names = _parse_cast_names(movie.get("cast"))

    if cast_names:
        parts.append("diễn viên: " + ", ".join(cast_names))
    released_at = str(movie.get("released_at") or "").strip()

    if released_at:
        parts.append("khởi chiếu: " + released_at[:10])
        days = _days_from_release(posted_at, released_at)

        if days is not None:
            direction = "trước" if days < 0 else "sau"
            parts.append(f"bài đăng {abs(days)} ngày {direction} khởi chiếu")

    return " | ".join(parts)


async def decide(
    content: str, movie: dict[str, Any], keyword: str | None, posted_at: Any = None
) -> dict[str, Any] | None:
    """Verdict {"label", "confidence", "reason"} khi model đủ chắc theo ngưỡng của nhãn; None khi chưa chắc / không có model."""

    if _failed or not settings.visobert_relevance_enabled:
        return None  # trả về ngay, không nhường event loop (giữ thứ tự gom lô của bên gọi)
    model = _model if _model is not None else await asyncio.to_thread(_get)

    if model is None:
        return None
    text = " ".join(content[:_CONTENT_CHARS].split())
    label, confidence = (await asyncio.to_thread(model.predict, [film_text(movie, keyword, posted_at)], [text]))[0]
    threshold = (
        settings.visobert_relevance_related_min if label == "related" else settings.visobert_relevance_not_related_min
    )

    if confidence < threshold:
        return None

    return {"label": label, "confidence": confidence, "reason": f"visobert ({confidence:.2f})"}

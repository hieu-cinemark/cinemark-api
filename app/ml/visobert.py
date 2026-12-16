"""Model cảm xúc bình luận chạy tại chỗ (ViSoBERT fine-tune: khen / chê / trung lập).

Chạy trước AI trả phí: câu đủ chắc (`settings.visobert_min_confidence`) lấy luôn, phần còn lại mới gọi model quyết định.
Cần `torch` + `transformers` (requirements-ml.txt) và thư mục model; thiếu thì `predict()` trả None và bên gọi bỏ qua
bước này. Hai loại model: "post" (bài đăng, `settings.visobert_model_dir`) và "comment" (bình luận,
`settings.visobert_comment_model_dir`; để trống thì dùng chung model bài đăng). Mỗi thư mục nạp một lần, nên đổi model
chỉ cần trỏ biến môi trường sang thư mục mới (không ghi đè thư mục cũ) và có thể quay lại ngay.
"""

from __future__ import annotations

import asyncio
import threading
from pathlib import Path

from app.core.config import settings
from app.core.logging import get_logger

logger = get_logger(__name__)

_LABELS = {"NEG": "negative", "POS": "positive", "NEU": "neutral"}
_MAX_TOKENS = 256
_ROOT = Path(__file__).resolve().parents[2]

# Mỗi thư mục model nạp tối đa một lần; thư mục nạp lỗi nhớ lại để không thử lại mỗi lượt gọi.
_models: dict[Path, _Classifier] = {}
_failed: set[Path] = set()
_lock = threading.Lock()


def model_dir_for(kind: str = "post") -> Path:
    """Thư mục model cho `kind` ("comment" / "post"): bình luận dùng `visobert_comment_model_dir`, để trống thì dùng
    chung `visobert_model_dir` với bài đăng. Đường dẫn tương đối tính từ thư mục gốc repo."""
    name = settings.visobert_model_dir

    if kind == "comment" and settings.visobert_comment_model_dir.strip():
        name = settings.visobert_comment_model_dir.strip()

    path = Path(name)

    if path.is_absolute():
        return path

    return _ROOT / path


class _Classifier:
    def __init__(self, model_dir: Path) -> None:
        """Khởi tạo `_Classifier`."""
        import torch
        from transformers import AutoModelForSequenceClassification, PreTrainedTokenizerFast

        self._torch = torch
        self.device = "cuda" if torch.cuda.is_available() else "mps" if torch.backends.mps.is_available() else "cpu"
        # AutoTokenizer của transformers 5 lỗi với tokenizer XLM-R của model này - nạp thẳng tokenizer.json.
        self.tokenizer = PreTrainedTokenizerFast.from_pretrained(str(model_dir))
        self.model = AutoModelForSequenceClassification.from_pretrained(str(model_dir)).to(self.device).eval()
        self.id2label = {int(k): _LABELS[v] for k, v in self.model.config.id2label.items()}

    def predict(self, texts: list[str]) -> list[tuple[str, float]]:
        """Dự đoán nhãn cảm xúc theo lô văn bản với ViSoBERT."""
        torch = self._torch
        order = sorted(range(len(texts)), key=lambda i: len(texts[i]))
        results: dict[int, tuple[str, float]] = {}
        batch = max(1, settings.visobert_batch_size)
        with torch.inference_mode():
            for start in range(0, len(order), batch):
                idx = order[start : start + batch]
                enc = self.tokenizer(
                    [texts[i] for i in idx], padding=True, truncation=True, max_length=_MAX_TOKENS, return_tensors="pt"
                ).to(self.device)
                probs = torch.softmax(self.model(**enc).logits.float(), dim=-1).cpu()
                conf, label = probs.max(dim=-1)
                for i, c, lab in zip(idx, conf.tolist(), label.tolist(), strict=True):
                    results[i] = (self.id2label[lab], round(c, 4))

        return [results[i] for i in range(len(texts))]


def _get(kind: str = "post") -> _Classifier | None:
    if not settings.visobert_enabled:
        return None

    model_dir = model_dir_for(kind)

    if model_dir in _models:
        return _models[model_dir]

    if model_dir in _failed:
        return None

    with _lock:
        if model_dir in _models:
            return _models[model_dir]

        if model_dir in _failed:
            return None

        try:
            if not (model_dir / "model.safetensors").exists():
                raise FileNotFoundError(str(model_dir))

            classifier = _Classifier(model_dir)
            _models[model_dir] = classifier
            logger.info("visobert_loaded", model_dir=str(model_dir), device=classifier.device, kind=kind)
        except Exception as exc:  # noqa: BLE001 - thiếu torch/model: bỏ qua bước này, đi thẳng sang Bee
            _failed.add(model_dir)
            logger.warning("visobert_unavailable", model_dir=str(model_dir), error=exc)

    return _models.get(model_dir)


async def predict(texts: list[str], kind: str = "post") -> list[tuple[str, float]] | None:
    """(nhãn, độ tự tin) cho từng câu, cùng thứ tự; None khi model không dùng được. `kind`: "comment" hoặc "post"."""
    model = await asyncio.to_thread(_get, kind)

    if model is None or not texts:
        return None

    return await asyncio.to_thread(model.predict, texts)

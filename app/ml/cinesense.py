"""CineSense v2: một model đa nhiệm (cảm xúc, giai đoạn khán giả, đối tượng bị chê) trên xlm-roberta-base.

Port tối giản của cinesense_infer.py (~/cinemark-ml/cinesense) chỉ để suy luận: nạp trọng số fp16 đã xuất bởi
scripts/tools/export_cinesense.py (upcast fp32 khi nạp), mã hoá đầu vào đúng như lúc train và trả xác suất của 3 đầu.
Không nạp trong ingest/web - chỉ job scripts/jobs/cinesense_label.py dùng. torch/transformers import lười để module
này import được trên máy không có torch.

Đầu vào mỗi dòng (dict): type ("post"/"comment"), film (tên phim, có thể rỗng), text, context (nội dung bài gốc, chỉ bình luận dùng).
Đầu ra mỗi dòng: {"sent": {pos, neu, neg, irr}, "stage": {hong, da_xem, khac}, "neg": {none, phim, nguoi, cai_nhau, rap}}.
"""

from __future__ import annotations

import json
import threading
from pathlib import Path
from typing import Any

from app.core.config import settings
from app.core.logging import get_logger

logger = get_logger(__name__)

ROOT = Path(__file__).resolve().parents[2]
MAX_LEN = 160
MAX_CONTEXT_CHARS = 150
MAX_TEXT_CHARS = 500

HEADS: dict[str, list[str]] = {
    "sent": ["pos", "neu", "neg", "irr"],
    "stage": ["hong", "da_xem", "khac"],
    "neg": ["none", "phim", "nguoi", "cai_nhau", "rap"],
}

_cache: dict[Path, CineSense] = {}
_lock = threading.Lock()


def model_dir() -> Path:
    """Thư mục model theo `settings.cinesense_model_dir` (CINESENSE_MODEL_DIR); đường dẫn tương đối tính từ gốc repo."""
    path = Path(settings.cinesense_model_dir)

    if path.is_absolute():
        return path

    return ROOT / path


def build_segments(row_type: str, film: str | None, text: str | None, context: str | None) -> tuple[str, str]:
    """Hai đoạn đầu vào: [POST]/[COMMENT] + tên phim, và nội dung (+ ngữ cảnh bài gốc <= 150 ký tự cho bình luận)."""
    tag = "[POST]"

    if row_type != "post":
        tag = "[COMMENT]"
    first = tag

    if film:
        first = tag + " " + film
    second = " ".join((text or "").split())[:MAX_TEXT_CHARS]

    if row_type != "post" and context:
        ctx = " ".join(context.split())[:MAX_CONTEXT_CHARS]

        if ctx:
            second = second + " || " + ctx

    return first, second


def encode(tokenizer: Any, rows: list[dict[str, Any]], max_len: int = MAX_LEN) -> Any:
    """Mã hoá một lô dòng thành tensor, cắt chỉ ở đoạn thứ hai (nội dung)."""
    firsts: list[str] = []
    seconds: list[str] = []

    for row in rows:
        first, second = build_segments(
            row.get("type", "comment"), row.get("film", ""), row.get("text", ""), row.get("context", "")
        )
        firsts.append(first)
        seconds.append(second)

    return tokenizer(firsts, seconds, truncation="only_second", max_length=max_len, padding=True, return_tensors="pt")


def pick_device(torch: Any) -> str:
    """Thiết bị tốt nhất đang có: cuda, rồi mps (Mac M1), rồi cpu."""
    if torch.cuda.is_available():
        return "cuda"

    if torch.backends.mps.is_available():
        return "mps"

    return "cpu"


def _model_class(torch: Any) -> Any:
    """Lớp model (encoder dùng chung + 3 đầu tuyến tính) - dựng lười để module không cần torch lúc import."""
    nn = torch.nn

    class CineSenseModel(nn.Module):
        def __init__(self, encoder: Any) -> None:
            super().__init__()
            self.encoder = encoder
            hidden = encoder.config.hidden_size
            self.dropout = nn.Dropout(0.1)
            self.head_sent = nn.Linear(hidden, len(HEADS["sent"]))
            self.head_stage = nn.Linear(hidden, len(HEADS["stage"]))
            self.head_neg = nn.Linear(hidden, len(HEADS["neg"]))

        def forward(self, input_ids: Any, attention_mask: Any) -> dict[str, Any]:
            out = self.encoder(input_ids=input_ids, attention_mask=attention_mask)
            pooled = self.dropout(out.last_hidden_state[:, 0])

            return {
                "sent": self.head_sent(pooled),
                "stage": self.head_stage(pooled),
                "neg": self.head_neg(pooled),
            }

    return CineSenseModel


def load_tokenizer(source: str | Path) -> Any:
    """Tokenizer đọc thẳng tokenizer.json. AutoTokenizer của transformers 5 nạp hỏng tokenizer XLM-R (xem app/ml/visobert.py),
    nên dùng PreTrainedTokenizerFast giống scripts/common/torch_runtime.load_tokenizer."""
    from transformers import PreTrainedTokenizerFast

    return PreTrainedTokenizerFast.from_pretrained(str(source))


class CineSense:
    """Model + tokenizer đã nạp; `predict_batch` trả xác suất cho từng dòng."""

    def __init__(self, directory: Path, batch_size: int | None = None) -> None:
        import torch
        from transformers import AutoConfig, AutoModel

        self._torch = torch
        self.directory = directory
        self.batch_size = max(1, batch_size or settings.cinesense_batch_size)
        self.device = pick_device(torch)
        self.tokenizer = load_tokenizer(directory)

        with open(directory / "cinesense_config.json", encoding="utf-8") as f:
            config = json.load(f)
        self.max_len = int(config.get("max_len", MAX_LEN))
        self.heads: dict[str, list[str]] = {}

        for name, head in config["heads"].items():
            self.heads[name] = [head["id2label"][str(i)] for i in range(len(head["id2label"]))]
        encoder_config = AutoConfig.from_pretrained(str(directory / "encoder_config"))
        encoder = AutoModel.from_config(encoder_config, add_pooling_layer=False)
        model = _model_class(torch)(encoder)
        state = torch.load(directory / "model.pt", map_location="cpu", weights_only=True)
        # Trọng số lưu fp16 cho gọn (export_cinesense.py) - nạp lên fp32 để tính như lúc train.
        fp32_state = {}

        for key, value in state.items():
            if value.is_floating_point():
                fp32_state[key] = value.float()
            else:
                fp32_state[key] = value
        model.load_state_dict(fp32_state)
        self.model = model.to(self.device).eval()

    def predict_batch(self, rows: list[dict[str, Any]]) -> list[dict[str, dict[str, float]]]:
        """Xác suất 3 đầu cho từng dòng, đúng thứ tự `rows` (nội bộ sắp theo độ dài để lô ít đệm thừa)."""
        torch = self._torch
        order = sorted(range(len(rows)), key=lambda i: len(rows[i].get("text") or ""))
        results: list[dict[str, dict[str, float]] | None] = [None] * len(rows)

        with torch.inference_mode():
            for start in range(0, len(order), self.batch_size):
                idx = order[start : start + self.batch_size]
                enc = encode(self.tokenizer, [rows[i] for i in idx], self.max_len).to(self.device)
                logits = self.model(enc["input_ids"], enc["attention_mask"])
                probs = {name: torch.softmax(logits[name].float(), dim=-1).cpu().tolist() for name in self.heads}

                for position, i in enumerate(idx):
                    item: dict[str, dict[str, float]] = {}

                    for name, labels in self.heads.items():
                        item[name] = {label: probs[name][position][k] for k, label in enumerate(labels)}
                    results[i] = item

        return [item for item in results if item is not None]


def load(directory: Path | None = None, batch_size: int | None = None) -> CineSense:
    """Nạp model một lần cho mỗi thư mục (cache theo đường dẫn)."""
    path = directory or model_dir()

    with _lock:
        if path not in _cache:
            _cache[path] = CineSense(path, batch_size)
            logger.info("cinesense_loaded", model_dir=str(path), device=_cache[path].device)

        return _cache[path]

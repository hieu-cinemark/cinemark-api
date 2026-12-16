"""Phần torch dùng chung của job gán nhãn và script huấn luyện ViSoBERT. Mọi hàm nhận `torch` / `transformers` từ nơi gọi
(import lười ở script) để import module này không kéo theo torch."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

WARMUP_FRACTION = 0.06


def pick_device(torch: Any) -> str:
    """Thiết bị tốt nhất đang có: cuda, rồi mps (Mac M1), rồi cpu."""
    if torch.cuda.is_available():
        return "cuda"
    if torch.backends.mps.is_available():
        return "mps"
    return "cpu"


def load_tokenizer(source: str | Path) -> Any:
    """Nạp tokenizer ViSoBERT. AutoTokenizer của transformers 5 nạp hỏng tokenizer XLM-R của ViSoBERT nên nạp thẳng tokenizer.json.

    Args:
        source: Nguồn của dữ liệu hoặc yêu cầu.
    """
    from transformers import PreTrainedTokenizerFast

    return PreTrainedTokenizerFast.from_pretrained(source)


def train_steps(epochs: int, rows: int, batch_size: int) -> int:
    """Tổng số bước tối ưu: số epoch x số lô mỗi epoch (làm tròn lên)."""
    return epochs * ((rows + batch_size - 1) // batch_size)


def warmup_linear_scheduler(torch: Any, optimizer: Any, steps: int) -> Any:
    """Lịch học: tăng tuyến tính trong 6% bước đầu rồi giảm tuyến tính về 0."""
    return torch.optim.lr_scheduler.LambdaLR(
        optimizer, lambda s: min(1.0, s / max(1, steps * WARMUP_FRACTION)) * max(0.0, (steps - s) / steps)
    )


def text_batches(
    torch: Any,
    tokenizer: Any,
    device: str,
    label_id: dict[str, int],
    rows: list[dict[str, str]],
    size: int,
    max_tokens: int,
) -> Iterator[tuple[Any, Any]]:
    """Chia `rows` (mỗi dòng có "text" và "label") thành từng lô (mã hoá văn bản, nhãn dạng số) đã đưa lên `device`."""
    for start in range(0, len(rows), size):
        chunk = rows[start : start + size]
        enc = tokenizer(
            [" ".join(row["text"].split()) for row in chunk],
            padding=True,
            truncation=True,
            max_length=max_tokens,
            return_tensors="pt",
        ).to(device)
        yield enc, torch.tensor([label_id[row["label"]] for row in chunk], device=device)

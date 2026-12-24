"""Xuất bản gọn của model CineSense để chép lên VPS: trọng số fp16 (khi nạp tự upcast fp32, xem app/ml/cinesense.py),
kèm tokenizer và config. Bản train gốc (model.pt fp32 ~1.1GB) giữ nguyên ở thư mục nguồn.

    python -m scripts.tools.export_cinesense --src ~/cinemark-ml/cinesense/models/cinesense-xlmr-v2 --out ~/cinemark-ml/cinesense/export/cinesense-v2
"""

from __future__ import annotations

import argparse
import shutil
from pathlib import Path

from app.core.logging import get_logger

logger = get_logger(__name__)

COPY_FILES = ("tokenizer.json", "tokenizer_config.json", "cinesense_config.json")


def export(src: Path, out: Path) -> None:
    """Chép tokenizer/config và ghi model.pt dạng fp16 vào thư mục `out`."""
    import torch

    out.mkdir(parents=True, exist_ok=True)
    state = torch.load(src / "model.pt", map_location="cpu", weights_only=True)
    half_state = {}

    for key, value in state.items():
        if value.is_floating_point():
            half_state[key] = value.detach().cpu().half()
        else:
            half_state[key] = value.detach().cpu()
    torch.save(half_state, out / "model.pt")

    for name in COPY_FILES:
        shutil.copy2(src / name, out / name)
    shutil.copytree(src / "encoder_config", out / "encoder_config", dirs_exist_ok=True)
    logger.info("cinesense_exported", src=str(src), out=str(out), tensors=len(half_state))


def main() -> None:
    """Điểm vào dòng lệnh."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--src", required=True, type=Path, help="thư mục model gốc (model.pt fp32)")
    parser.add_argument("--out", required=True, type=Path, help="thư mục ghi bản fp16")
    args = parser.parse_args()
    export(args.src.expanduser(), args.out.expanduser())


if __name__ == "__main__":
    main()

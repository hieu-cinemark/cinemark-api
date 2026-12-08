# scripts/ml

Gán nhãn dữ liệu bằng AI (`*_haiku.py`) và fine-tune ViSoBERT (`*_finetune.py`, `author_tier_train.py`). Dữ liệu và model ra nằm ngoài git
(`data/`, `models/`). Phần torch và log dùng chung của các script train nằm ở `scripts/common/`.
`author_tier_train.py` được `scripts/jobs/author_tier_retrain.py` chạy bằng đường dẫn file nên không đổi chỗ.

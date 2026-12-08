# scripts/common

Phần dùng chung của các job gán nhãn (`scripts/jobs/*_label.py`) và script huấn luyện (`scripts/ml/*_finetune.py`),
để mỗi script chỉ giữ phần riêng của nó.

- `torch_runtime.py`: chọn thiết bị (cuda / mps / cpu), nạp tokenizer ViSoBERT, lịch học warmup + giảm tuyến tính, dựng lô huấn luyện.
- `labeling.py`: đổi `--days` thành mốc thời gian, dựng câu `UPDATE ... FROM json_each` ghi hàng loạt, tham số dòng lệnh chung,
  chia danh sách thành khối, ghi log xem thử khi `--dry-run`.

Quy ước: ở đây chỉ có hàm thuần hoặc hàm bọc mỏng; truy vấn D1 và model cụ thể vẫn nằm trong từng script.
Script gọi D1 qua tên `d1_query` / `d1_exec` của chính nó (test vá các tên đó trên module của script).

# scripts

Chạy bằng `python -m scripts.<thư mục>.<tên>` từ gốc repo.

- `jobs/`: job chạy định kỳ (systemd timer) hoặc chạy tay khi cần. Module trong unit systemd là hợp đồng với VPS, không đổi đường dẫn
  (`tests/deploy/test_systemd_entrypoints.py` kiểm tra).
- `clusters/`: pipeline gom nhóm bình luận cho Social Topic (gom cụm, đặt tên, tổng kết, đưa lên D1, đặt tên cảnh).
- `ml/`: gán nhãn dữ liệu bằng AI và train model.
- `common/`: phần dùng chung của job gán nhãn và script train (thiết bị torch, tokenizer, lịch học, câu UPDATE hàng loạt, log).
- `tools/`: công cụ chạy tay: thử nghiệm, dọn dữ liệu, backfill.
- `archive/`: script chạy một lần, không còn nơi nào tham chiếu; xem `archive/README.md`.

Mọi script ghi log theo mã sự kiện (`logger.info("ten_su_kien", ...)`, câu tiếng Việt ở `app/core/log_messages.py`), không dùng `print`
(trừ `archive/`).

Các job trong `jobs/` và các script chạy tay trong `tools/`, `ml/` dựng query D1 bằng SQLAlchemy Core (`d1_exec`,
xem `app/repositories/d1/README.md`). Script viết SQL thuần chỉ khi cần mẹo riêng của D1: DDL
(`CREATE`/`ALTER`/`PRAGMA`), dấu `+` chặn index, và `INSERT ... SELECT` / upsert hàng loạt qua `json_each`.

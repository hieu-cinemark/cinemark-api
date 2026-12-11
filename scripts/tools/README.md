# scripts/tools

Công cụ chạy tay: thử nghiệm khía cạnh (`aspect_probe`), backfill, dọn dữ liệu, kéo bản sao D1 về máy. Đọc docstring đầu file
trước khi chạy: nhiều công cụ ghi vào D1 production. Pipeline gom nhóm bình luận đã chuyển sang `scripts/clusters/`;
script chạy một lần xong việc thì xoá, xem lịch sử git.

`run_now.py` là cửa chung để chạy ngay các job của scheduler (kiểm tra tài khoản, vòng bình luận, chụp quy mô hashtag, dọn bài không
liên quan, tìm thêm câu tìm kiếm, đánh dấu bài trend): `python -m scripts.tools.run_now <job> [tuỳ chọn]`, xem docstring đầu file.

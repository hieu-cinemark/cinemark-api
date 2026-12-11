# app/services/reports

Report Social Topic: logic tạo report (`social_topic.py`), hàng đợi bền trên Redis cho nút "Tạo report" bấm tay
(`report_queue.py`), ngày hẹn tạo report (`report_schedule.py`). Lời gọi AI ở `app/ai/tasks/report.py`.

## Hàng đợi report bấm tay

- `POST /movies/{id}/generate-report` chỉ xếp job vào Redis; nhịp `report_jobs_tick` của `cinemark-scheduler` lấy job ra
  chạy nền. API restart không làm mất job.
- Report bấm tay chạy MỘT cái một lúc trong scheduler, và dùng chung semaphore số lời gọi AI đồng thời
  (`ai_provider_concurrency`) với job `ai_jobs` và `report_schedule` nên có thể chậm hơn khi các việc đó đang chạy.
- Job running có lease 25 phút; hết lease (scheduler chết) thì được xếp lại, tối đa 2 lượt chạy rồi failed.
- Khi deploy phải restart API và scheduler cùng nhau (route mới đọc Redis, runner nằm trong scheduler).
- Key Redis và chi tiết trạng thái: docstring đầu `report_queue.py`.

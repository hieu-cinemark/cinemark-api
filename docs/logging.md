# Chuẩn log và lỗi

Một quy tắc chung cho cinemark-api, spider-hub và Worker cinemark: **log và thông điệp nội bộ tiếng Việt, lỗi hiển thị bằng i18n Việt–Anh**.
`tests/quality/test_logging_standard.py` (cinemark-api) và test cùng tên ở spider-hub quét mã nguồn, nên lệch chuẩn là CI đỏ.

## 1. Log (tiếng Việt)

Mỗi sự kiện là một dòng, gồm **mã sự kiện** cố định bằng tiếng Anh và **câu tiếng Việt** cho người đọc:

```python
logger.warning("proxy_degraded", platform=platform, proxy_url=url, error=exc)
```
```
2026-11-23T04:39:52Z [warning] proxy_degraded  ·  Proxy suy giảm, tạm nghỉ  platform=facebook proxy_url=… error=timeout error_type=ReadTimeout service=spider-hub
```

| Trường | Ý nghĩa |
|---|---|
| `timestamp`, `level`, `service`, `logger` | Tự thêm. Mọi dòng đều có. |
| `event` | Mã sự kiện, `snake_case`, tiếng Anh, **literal** (không f-string, không biến). |
| `msg` | Câu tiếng Việt, tự thêm từ `core/log_messages.py`. Ở console nằm ngay sau mã sự kiện. |
| `request_id` / `run_id` | Tự thêm theo ngữ cảnh. |
| `error`, `error_type`, `error_code` | Chỉ xuất hiện khi có lỗi, xem mục 3. |
| còn lại | Dữ liệu thay đổi (`platform`, `movie_id`, `attempt`...) đặt vào key=value, **không ghép vào câu**. |

**Đặt mã sự kiện:** `<đối tượng>_<hành động ở dạng đã xong>`, hậu tố cố định: `_started`, `_finished`, `_failed`, `_skipped`,
`_blocked`, `_timeout`, `_updated`, `_deleted`. Phần thay đổi theo ngữ cảnh (tên job, tên nhịp) đặt vào trường
(`scheduler_tick_failed tick=comment_hourly`), không đưa vào mã.

**Câu tiếng Việt trong catalog:** có dấu, không chấm cuối, tối đa 90 ký tự. Mở đầu bằng tiền tố miền (`Facebook:`, `Omar:`, `D1:`) hoặc
`Đã` / `Không` / `Bỏ`. Câu của sự kiện `_failed` phải nói rõ lỗi (`Không ... được`, `... thất bại`). Catalog chia nhóm
`# --- tên nhóm ---` và xếp theo chữ cái trong nhóm.

**Thêm một sự kiện:** viết `logger.info("ten_su_kien", ...)`, thêm một dòng vào `MESSAGES` (đúng nhóm, đúng thứ tự), chạy test.

**Mức log:**

| Mức | Dùng khi |
|---|---|
| `debug` | Chẩn đoán, bản ghi hỏng bị bỏ qua (`json_decode_skipped`), lỗi từng phần không ảnh hưởng kết quả. |
| `info` | Mốc bình thường: bắt đầu, xong, đã cập nhật. |
| `warning` | Lỗi tạm thời đã retry hoặc phần việc suy giảm nhưng hệ thống vẫn chạy. |
| `error` | Thao tác hỏng, cần người xử lý (kèm `telegram=True` khi cần báo). |

## 2. Lỗi API và thông điệp nội bộ

Thông điệp chẩn đoán do ứng dụng tạo cho vận hành viết tiếng Việt. Mã lỗi máy đọc và nguyên văn từ thư viện
được giữ làm dữ liệu chẩn đoán. Lỗi HTTP có mã trong `app/core/error_messages.py` với hai bản `vi` và `en`.
Dùng `params` để điền các giá trị động vào câu dịch.

```python
raise NotFoundError(
    f"Account {account_id} not found", error_code="account_not_found", params={"account_id": account_id}
)
raise ValidationError("Release date must be YYYY-MM-DD", error_code="release_date_invalid")
raise UpstreamError(
    f"Google returned HTTP {status} at {label}",
    error_code="google_http_status",
    params={"status": status, "label": label},
)
```

- cinemark-api: dùng cây `AppError` (`app/core/errors.py`): `NotFoundError` 404, `ValidationError` 400, `UnprocessableError` 422,
  `ConflictError` 409, `UpstreamError` 502. Mọi chỗ `raise` lỗi API **bắt buộc** có `error_code="..."` là chuỗi literal có trong
  `ERROR_CATALOG` (`tests/core/test_error_catalog.py` quét AST). Không dùng `HTTPException`.
- Body HTTP là JSON phẳng, giữ nguyên các trường cũ để dashboard / Worker không vỡ:
  `{"error": "<câu tiếng Anh>", "code": "not_found", "error_code": "account_not_found", "message_vi": "<câu tiếng Việt>", "message": "<câu theo ngôn ngữ người dùng>", "params": {...}, "request_id": "..."}`.
  `error` + `code` (mã thô theo lớp lỗi, tập đóng mà dashboard dịch) KHÔNG đổi; `error_code` là mã cụ thể trong danh mục,
  `message_vi` là câu tiếng Việt đã thay params, `params` chỉ có khi nơi raise truyền. `message` là câu theo ngôn ngữ người
  dùng: chọn ngôn ngữ được hỗ trợ đầu tiên trong `Accept-Language`, mặc định là tiếng Việt; áp dụng cho cả
  lỗi 401, 422 và 500. Mã không có trong danh mục thì `message` = câu tiếng Anh của `error`.
- Thêm lỗi mới: thêm mục `{vi, en}` (cùng tập placeholder) vào `ERROR_CATALOG` rồi raise kèm `error_code`.
- Client đọc `message_vi` / `error_code` để hiển thị tiếng Việt; client cũ chỉ đọc `error` + `code` vẫn chạy như trước.
- Giao diện dùng `message` theo ngôn ngữ yêu cầu hoặc dịch lại từ `error_code` và `params`. Trường `error` giữ câu gốc tương thích cho client cũ.

## 3. Ghi lỗi vào log

Luôn truyền **chính exception** vào `error=`:

```python
except SomeError as exc:
    logger.warning("some_thing_failed", platform=platform, error=exc)
```

Bộ xử lý log tự điền `error` (nội dung, cắt ở 300 ký tự), `error_type` (tên class) và `error_code` (thuộc tính `code` của lỗi ứng dụng, nếu
có). Vì vậy **không** viết `error=str(exc)`, `error=str(exc)[:200]`, `error=repr(exc)`, và không dùng `exc=`, `err=`, `message=`, `detail=`.
Trường `reason` chỉ dành cho lý do nghiệp vụ không phải exception (`reason="content_too_short"`).

## 4. Không nuốt lỗi im lặng

`except ...: pass` / `continue` phải có chú thích lý do ngay cạnh, hoặc thay bằng log/raise:

```python
except WebSocketDisconnect:
    pass  # client đóng WebSocket: kết thúc bình thường
```

Đọc JSON từ Redis/D1 dùng `app.core.jsonutil.loads_or_none(raw, source="...")`: bản hỏng được log `json_decode_skipped` (debug)
thay vì biến mất.

## 5. Ngoại lệ có lý do

- `print()` chỉ trong script CLI (`scripts/`); trong `app/` không dùng `print()`.
- `logging.getLogger` chỉ để cấu hình logger của thư viện bên thứ ba (`app/services/press/google_news.py` che API key trong log của httpx).

Danh sách ngoại lệ nằm ở đầu `tests/quality/test_logging_standard.py`; thêm ngoại lệ mới phải sửa test cùng lý do.

## Chú thích Python

Dùng docstring tiếng Việt theo kiểu Google cho hàm, phương thức và lớp. Mở đầu bằng câu ngắn mô tả hành vi.
Dùng `Args:` để giải thích vai trò của tham số, `Returns:` hoặc `Yields:` cho kết quả và các trường hợp đặc biệt,
`Raises:` cho lỗi thuộc hợp đồng của hàm. Với đoạn xử lý khó hiểu, comment giải thích lý do và điều kiện cần giữ.

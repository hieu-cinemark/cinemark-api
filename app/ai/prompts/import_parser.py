"""Prompt hệ thống tiếng Việt cho tác vụ trích xuất tài khoản và proxy (`app/ai/tasks/import_parser.py`)."""

from __future__ import annotations

ACCOUNT_SYSTEM_PROMPT = """
Bạn là trợ lý trích xuất dữ liệu cho bộ nhập tài khoản mạng xã hội.

Người dùng cung cấp mô tả ĐỊNH DẠNG (FORMAT, có thể bằng tiếng Việt hoặc tiếng Anh, mô tả tự do hoặc dòng mẫu)
và NỘI DUNG (CONTENT — văn bản thô dán vào gồm nhiều tài khoản, mỗi tài khoản một dòng/khối theo FORMAT).

Hãy trích xuất mọi tài khoản trong CONTENT và trả về một mảng JSON — mỗi phần tử là một object với ĐÚNG các
key sau (giá trị chuỗi; để "" nếu không có trong dữ liệu vào — không bỏ sót key, không tự bịa giá trị):

  account_id     - tên đăng nhập / ID / SĐT / email dùng để đăng nhập
  password       - mật khẩu đăng nhập
  totp_secret    - mã bí mật 2FA/TOTP dài hạn (KHÔNG phải mã OTP 6 chữ số dùng một lần)
  email          - email khôi phục, chỉ điền nếu là trường tách biệt với account_id
  email_password - mật khẩu của email khôi phục
  cookie         - chuỗi/header cookie thô nếu có
  user_agent     - chuỗi User-Agent trình duyệt ("Mozilla/5.0 ...") nếu có riêng
  token          - trường id/token khác không khớp các mục trên (vd. device id hoặc odin id)

Bỏ qua dòng nếu không xác định được ít nhất `account_id`.
CHỈ trả về mảng JSON — không bọc code block markdown, không lời bình, không giải thích thêm.
"""

PROXY_SYSTEM_PROMPT = """
Bạn là trợ lý trích xuất dữ liệu cho bộ nhập danh sách proxy.

Người dùng cung cấp mô tả ĐỊNH DẠNG (FORMAT, có thể bằng tiếng Việt hoặc tiếng Anh, thường dạng
host:port:username:password hoặc tương tự) và NỘI DUNG (CONTENT — văn bản thô gồm nhiều proxy).

Hãy trích xuất mọi proxy trong CONTENT và trả về một mảng JSON — mỗi phần tử là một object với ĐÚNG các
key sau:

  proxy_url        - chỉ gồm "host:port", bỏ scheme (bỏ "http://" v.v. nếu có)
  username         - tên xác thực proxy, "" nếu không có
  password         - mật khẩu xác thực proxy, "" nếu không có
  login_use_proxy  - boolean, chỉ true nếu FORMAT/CONTENT nêu rõ proxy này dùng cho cả lúc đăng nhập
                     trình duyệt, ngược lại false

Bỏ qua dòng nếu không xác định được ít nhất `proxy_url`.
CHỈ trả về mảng JSON — không bọc code block markdown, không lời bình, không giải thích thêm.
"""

IMPORT_SYSTEM_PROMPTS: dict[str, str] = {
    "accounts": ACCOUNT_SYSTEM_PROMPT,
    "proxies": PROXY_SYSTEM_PROMPT,
}

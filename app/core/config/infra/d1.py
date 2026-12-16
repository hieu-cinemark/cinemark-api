"""Cloudflare D1 (HTTP query API), chế độ database local và bảng tổng hợp bài theo ngày."""

from __future__ import annotations

from pydantic import BaseModel

from app.core.config.paths import _REPO_ROOT


class D1Settings(BaseModel):
    """Cloudflare D1 (HTTP query API), chế độ database local và bảng tổng hợp bài theo ngày."""

    # Cloudflare D1 - cho ingest consumer đọc/ghi database D1 của cinemark-scraper qua
    # HTTP query API của Cloudflare (binding D1 chỉ có bên trong Worker; đây là cách duy
    # nhất để vào từ một tiến trình VPS thường). Xem app/clients/databases/d1.py. Tất cả đều không
    # bắt buộc - thiếu thì các lời gọi D1 bị bỏ qua (không phải lỗi).
    cloudflare_account_id: str | None = None
    cloudflare_api_token: str | None = None
    cloudflare_d1_database_id: str | None = None

    # Hai database D1 khác của Worker cinemark (cùng tài khoản): "app" = cinemark-db (nhãn tác giả, author_ai_*), "config"
    # = cinemark-config-db (settings). Dùng cho các job AI chuyển từ Worker sang (app/services/authors, app/services/review_angles, 10/11/2026); thiếu
    # thì các job đó tự bỏ qua. Lấy id trong wrangler.toml của repo cinemark.
    cloudflare_d1_app_database_id: str | None = None
    cloudflare_d1_config_database_id: str | None = None

    # "local" trỏ d1_query() của app.repositories.d1.store vào một file SQLite local thay vì HTTP
    # query API của Cloudflare - không tốn quota đọc dòng hằng ngày của D1 khi dev/test ở
    # local. Trước đây mặc định trỏ tới bản sao do repo anh em cinemark-be duy trì
    # (scripts/pull-local-db.js) - repo đó không còn trong workspace này, nên bản sao giờ
    # nằm ở đây (xem scripts/tools/pull_local_db.py, bản thay thế của repo này). Làm mới bằng
    # `python -m scripts.tools.pull_local_db` khi dữ liệu local đã cũ (sao chép toàn bộ - mọi
    # bảng, mọi dòng - mới từ D1 thật mỗi lần chạy; chạy lại lúc nào cũng an toàn, nhưng
    # mỗi lần đều tốn quota đọc D1 thật).
    db_mode: str = "remote"  # "remote" | "local" — remote là Cloudflare D1
    local_db_path: str = str(_REPO_ROOT / ".local-db" / "scraper.sqlite")

    # Bảng tổng hợp bài theo ngày (app/services/stats/rollup/posts/post_rollup.py, chuyển từ Worker 27/11/2026): "off" | "shadow" (ghi
    # bảng _shadow để đối chiếu với bảng của Worker) | "live" (ghi bảng thật - chỉ bật khi settings.post_rollup_writer trong D1 là python).
    post_rollup_mode: str = "off"

    # Số request D1 (REST API) đồng thời mỗi tiến trình - xem app/clients/databases/d1.py.
    d1_max_concurrency: int = 8

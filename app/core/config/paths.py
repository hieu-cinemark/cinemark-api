"""Đường dẫn gốc của repo cinemark-api, dùng làm mặc định cho các đường dẫn trong cấu hình."""

from __future__ import annotations

from pathlib import Path

# app/core/config/paths.py -> lên 4 cấp là thư mục gốc repo (trước khi tách package là app/core/config.py, lên 3 cấp).
_REPO_ROOT = Path(__file__).resolve().parent.parent.parent.parent

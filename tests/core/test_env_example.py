"""`.env.example` phải liệt kê mọi biến môi trường mà Settings đọc (và không có biến nào Settings không đọc), để người cài mới
thấy đủ các núm chỉnh mà không phải lục `app/core/config/`. Dòng bắt đầu bằng "# TÊN=giá_trị" (giá trị mặc định đang dùng) cũng tính."""

import re

from app.core.config import Settings
from tests.support.paths import REPO_ROOT

# Trường cố tình không ghi vào .env.example: tên trường -> lý do.
HIDDEN_FIELDS: dict[str, str] = {}

# Biến có trong .env.example nhưng không phải trường Settings (do thư viện/ứng dụng khác đọc): tên biến -> lý do.
NON_SETTINGS_VARS: dict[str, str] = {}

ENV_LINE = re.compile(r"^\s*#?\s*([A-Z][A-Z0-9_]+)=", re.MULTILINE)


def _env_example_names() -> set[str]:
    """Tên biến xuất hiện trong .env.example (kể cả dòng đã comment ra)."""

    text = (REPO_ROOT / ".env.example").read_text(encoding="utf-8")
    return set(ENV_LINE.findall(text))


def test_every_settings_field_is_in_env_example() -> None:
    names = _env_example_names()
    missing = []
    for field in Settings.model_fields:
        if field in HIDDEN_FIELDS:
            continue
        if field.upper() not in names:
            missing.append(field.upper())
    assert not missing, f"Thiếu trong .env.example (thêm vào hoặc đưa vào HIDDEN_FIELDS kèm lý do): {missing}"


def test_env_example_has_no_unknown_variables() -> None:
    fields = {field.upper() for field in Settings.model_fields}
    unknown = []
    for name in _env_example_names():
        if name in fields or name in NON_SETTINGS_VARS:
            continue
        unknown.append(name)
    assert not unknown, f".env.example có biến không trường Settings nào đọc: {sorted(unknown)}"

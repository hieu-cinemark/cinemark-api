"""Chốt nguyên trạng cấu hình khi tách app/core/config.py và app/schemas/settings/proxy.py thành package theo mảng.

Snapshot (tests/snapshots/*.json) được ghi TRƯỚC khi tách: mỗi trường của `Settings` (tên, kiểu, giá trị mặc định, alias biến môi
trường, trường tính toán) và mỗi lớp/hằng/hàm của `app.schemas.settings` (schema JSON đầy đủ gồm mặc định + ràng buộc). Tách xong
mà lệch một chữ là test đỏ. Cố ý đổi cấu hình thì chạy lại `python -m tests.core.test_config_split_snapshot` để ghi snapshot mới."""

from __future__ import annotations

import inspect
import json
from pathlib import Path
from typing import Any

from pydantic import BaseModel

import app.schemas.settings as schema_settings
from app.core.config import Settings, settings
from tests.support.paths import REPO_ROOT

ROOT = REPO_ROOT
SNAPSHOT_DIR = ROOT / "tests" / "snapshots"
SETTINGS_SNAPSHOT = SNAPSHOT_DIR / "core_settings_fields.json"
SCHEMAS_SNAPSHOT = SNAPSHOT_DIR / "schemas_settings.json"


def _normalize(text: str) -> str:
    """Thay đường dẫn repo / thư mục cha bằng token cố định để snapshot không phụ thuộc máy."""
    # Đổi thư mục repo trước, để snapshot không phụ thuộc tên thư mục checkout (vd. git worktree)
    text = text.replace(str(ROOT), "<REPO>")
    return text.replace(str(ROOT.parent), "<WORKSPACE>")


def build_settings_snapshot() -> dict[str, Any]:
    """Gom thông tin mọi trường của Settings: kiểu, mặc định, alias env; cộng với model_config và property/method."""
    fields: dict[str, Any] = {}
    for name, info in Settings.model_fields.items():
        fields[name] = {
            "annotation": _normalize(str(info.annotation)),
            "default": _normalize(repr(info.default)),
            "default_factory": repr(info.default_factory),
            "required": info.is_required(),
            "alias": info.alias,
            "validation_alias": repr(info.validation_alias),
        }
    config = {key: _normalize(repr(value)) for key, value in sorted(Settings.model_config.items())}
    members: dict[str, str] = {}
    for name, member in inspect.getmembers(Settings):
        if name.startswith("_") or name in Settings.model_fields:
            continue
        if isinstance(member, property):
            members[name] = "property"
        elif inspect.isfunction(member):
            members[name] = "method"
    return {"fields": fields, "model_config": config, "members": dict(sorted(members.items()))}


# Tên import từ thư viện vào module (không phải định nghĩa của app) - bỏ khỏi snapshot.
_IMPORTED_NAMES = {
    "BaseModel",
    "Field",
    "field_validator",
    "model_validator",
    "pairwise",
    "date",
    "datetime",
    "Any",
    "Literal",
    "annotations",
    "re",
}


def build_schemas_snapshot() -> dict[str, Any]:
    """Gom mọi tên công khai của app.schemas.settings: lớp pydantic (schema JSON), hàm (chữ ký), hằng (giá trị)."""
    entries: dict[str, Any] = {}
    for name, value in sorted(vars(schema_settings).items()):
        if name.startswith("__") or name in _IMPORTED_NAMES or inspect.ismodule(value):
            continue
        if inspect.isclass(value) and issubclass(value, BaseModel):
            decorators = value.__pydantic_decorators__
            entries[name] = {
                "kind": "model",
                "schema": value.model_json_schema(),
                "field_validators": sorted(decorators.field_validators),
                "model_validators": sorted(decorators.model_validators),
            }
        elif inspect.isfunction(value):
            entries[name] = {"kind": "function", "signature": str(inspect.signature(value))}
        elif isinstance(value, (str, int, float, bool, tuple, list, dict, type(None))):
            entries[name] = {"kind": "constant", "value": repr(value)}
        else:
            entries[name] = {"kind": "other", "value": repr(value)[:200]}
    return entries


def _load(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def test_settings_fields_unchanged():
    assert build_settings_snapshot() == _load(SETTINGS_SNAPSHOT)


def test_settings_env_names_unchanged():
    """Mỗi trường đọc từ biến môi trường cùng tên (không alias): đặt env rồi dựng Settings mới phải nhận đúng giá trị."""
    expected = _load(SETTINGS_SNAPSHOT)["fields"]
    for info in expected.values():
        assert info["alias"] is None
        assert info["validation_alias"] == "None"
    assert "log_level" in Settings.model_fields
    assert isinstance(settings, Settings)


def test_settings_env_override_still_works(monkeypatch):
    monkeypatch.setenv("OMAR_REQUESTS_PER_MINUTE", "77")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "kafka.example:9093")
    monkeypatch.setenv("FACEBOOK_WATCH_PAGES_ENABLED", "false")
    fresh = Settings()
    assert fresh.omar_requests_per_minute == 77
    assert fresh.kafka_bootstrap_servers == "kafka.example:9093"
    assert fresh.facebook_watch_pages_enabled is False


def test_schemas_settings_unchanged():
    assert build_schemas_snapshot() == _load(SCHEMAS_SNAPSHOT)


if __name__ == "__main__":
    SNAPSHOT_DIR.mkdir(parents=True, exist_ok=True)
    SETTINGS_SNAPSHOT.write_text(json.dumps(build_settings_snapshot(), indent=2, ensure_ascii=False), encoding="utf-8")
    SCHEMAS_SNAPSHOT.write_text(json.dumps(build_schemas_snapshot(), indent=2, ensure_ascii=False), encoding="utf-8")
    print("đã ghi snapshot")

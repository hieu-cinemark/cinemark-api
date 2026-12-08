"""Mọi sự kiện log trong mã nguồn phải là mã snake_case VÀ có câu tiếng Việt trong core/log_messages.py (log mặc định tiếng Việt)."""

import ast
import re
from pathlib import Path

from app.core.log_messages import MESSAGES, describe

REPO = Path(__file__).resolve().parent.parent
# Quét cả app/ lẫn scripts/ (job và công cụ chạy tay cũng log theo cùng chuẩn)
SCAN_DIRS = [REPO / "app", REPO / "scripts"]
LEVELS = {"debug", "info", "warning", "error", "critical", "exception"}
SNAKE = re.compile(r"^[a-z][a-z0-9_]*$")


def _events() -> dict[str, str]:
    found = {}
    paths = []
    for scan_dir in SCAN_DIRS:
        paths.extend(scan_dir.rglob("*.py"))
    for path in paths:
        if "__pycache__" in path.parts:
            continue
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr in LEVELS
                and node.args
            ):
                continue
            owner = getattr(node.func.value, "id", None) or getattr(node.func.value, "attr", None)
            first = node.args[0]
            if owner not in ("logger", "log", "_logger"):
                continue
            # literal, hoặc `"a" if cond else "b"` với hai nhánh literal
            for branch in ast.walk(first) if isinstance(first, ast.IfExp) else [first]:
                if isinstance(branch, ast.Constant) and isinstance(branch.value, str):
                    found.setdefault(branch.value, f"{path.relative_to(REPO)}:{node.lineno}")
    return found


def test_every_event_is_snake_case_and_has_a_vietnamese_message():
    events = _events()
    bad = {e: w for e, w in events.items() if not SNAKE.match(e)}
    assert not bad, f"Mã sự kiện phải là snake_case (dữ liệu để trong key=value): {bad}"
    missing = {e: w for e, w in events.items() if e not in MESSAGES}
    assert not missing, "Thiếu câu tiếng Việt trong app.core.log_messages.py:\n" + "\n".join(
        f"  {e}  ({w})" for e, w in sorted(missing.items())
    )


def test_catalog_has_no_stale_or_english_entries():
    events = _events()
    stale = sorted(set(MESSAGES) - set(events))
    assert not stale, f"Sự kiện trong danh mục nhưng không còn trong mã: {stale[:10]}"
    assert all(re.search(r"[À-ỹ]|[a-z]", text) and text != key for key, text in MESSAGES.items())


def test_describe_falls_back_to_the_code():
    assert describe("proxy_settings_updated").startswith("Đã")
    assert describe("khong_co_trong_danh_muc") == "khong_co_trong_danh_muc"

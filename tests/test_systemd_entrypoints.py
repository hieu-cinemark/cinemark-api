"""Mọi module mà deploy/systemd/*.service chạy bằng `python -m <module>` phải import được: VPS không sửa unit nên đường dẫn
module là hợp đồng - refactor chuyển code đi đâu thì module cũ vẫn phải còn ở chỗ cũ (có thể chỉ là hàm main mỏng)."""

import importlib
import re
from pathlib import Path

import pytest

SYSTEMD_DIR = Path(__file__).resolve().parent.parent / "deploy" / "systemd"
EXEC_START = re.compile(r"^ExecStart=\S*python\S*\s+-m\s+(?P<module>[\w.]+)", re.MULTILINE)


def _systemd_modules() -> list[str]:
    modules: set[str] = set()
    for unit in sorted(SYSTEMD_DIR.glob("*.service")):
        modules.update(match.group("module") for match in EXEC_START.finditer(unit.read_text(encoding="utf-8")))
    return sorted(modules)


def test_systemd_units_name_at_least_the_known_entrypoints() -> None:
    modules = _systemd_modules()
    for expected in (
        "app.workers.ingest_consumer.main",
        "app.workers.scheduler.main",
        "scripts.jobs.aspect_label",
        "scripts.jobs.author_tier_label",
        "scripts.jobs.author_tier_retrain",
        "scripts.jobs.embed_comments",
        "scripts.jobs.post_visuals",
        "scripts.jobs.social_topic_reports",
        "scripts.jobs.stage_label",
        "scripts.jobs.topic_clusters",
        "scripts.jobs.visobert_label",
    ):
        assert expected in modules, f"unit systemd không còn gọi {expected}"


@pytest.mark.parametrize("module", _systemd_modules())
def test_systemd_entrypoint_is_importable(module: str) -> None:
    imported = importlib.import_module(module)
    assert imported.__file__, f"{module} không phải module thật"

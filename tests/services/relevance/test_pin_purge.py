"""Ghim hành vi purge_irrelevant_posts (app/services/relevance/cleanup.py) cho đợt refactor 5.

D1, R2, thời gian giả: mỗi kịch bản ghi lại theo thứ tự mọi câu SQL (kèm tham số), lần upload R2, lần ngủ, log, nội dung
file sao lưu cục bộ và kết quả trả về, rồi so mã băm với bản chụp từ code gốc.
"""

import asyncio
import json
import os
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from app.services.relevance import cleanup
from tests.support.pin_helpers import FakeLogger, digest

FIXED_NOW = datetime(2026, 12, 7, 9, 30, tzinfo=UTC)


class _FrozenDatetime(datetime):
    @classmethod
    def now(cls, tz=None):
        return FIXED_NOW


def _fake_sql(not_related, uncertain, named_ids, fail_on=None):
    """Hàm _run giả: trả dữ liệu theo dạng câu SQL; chuỗi `fail_on` có trong câu thì ném lỗi."""

    async def fake_run(sql, params):
        if fail_on and fail_on in sql:
            raise RuntimeError("d1 statement failed")
        if "FROM posts AS p" in sql:
            ids = []
            for param in params:
                if isinstance(param, str) and param.startswith("["):
                    ids = json.loads(param)
            rows = []
            for post_id in ids:
                if post_id in named_ids:
                    rows.append(
                        {
                            "id": post_id,
                            "content": "Anh Thư đóng vai này",
                            "title": "Phim",
                            "director": "",
                            "cast": '["Anh Thư"]',
                        }
                    )
                else:
                    rows.append(
                        {"id": post_id, "content": "rác quảng cáo", "title": "Phim", "director": "", "cast": ""}
                    )
            return rows
        if sql.startswith("SELECT posts.id, posts.platform") and "'not_related'" in sql:
            return [{"id": post_id, "platform": platform} for post_id, platform in not_related]
        if sql.startswith("SELECT posts.id, posts.platform"):
            return [{"id": post_id, "platform": platform} for post_id, platform in uncertain]
        if sql.startswith(("SELECT * FROM", "SELECT * \nFROM")):
            return [{"id": "row", "post_id": "x"}]
        if sql.startswith("SELECT count") or "count(*)" in sql.lower():
            if "GROUP BY" in sql:
                return [{"platform": "youtube", "n": 2}]
            return [{"n": 3}]
        if sql.startswith("DELETE"):
            return [{"x": 1}, {"x": 1}]
        return []

    return fake_run


def _run(
    *,
    not_related=(),
    uncertain=(),
    named=(),
    lake=True,
    call=None,
    batch_size=None,
    fail_on=None,
    subtract_raises=False,
    tmp_path,
    monkeypatch,
):
    events: list = []
    base_run = _fake_sql(not_related, uncertain, set(named), fail_on)

    async def fake_run(sql, params):
        events.append(["sql", sql, params])
        return await base_run(sql, params)

    async def fake_put(key, body):
        events.append(["put", key, len(body)])

    async def fake_subtract(post_rows, comment_rows):
        events.append(["subtract", len(post_rows), len(comment_rows)])
        if subtract_raises:
            raise ValueError("stats down")

    async def fake_sleep(seconds):
        events.append(["sleep", seconds])

    monkeypatch.setattr(cleanup, "_run", fake_run)
    monkeypatch.setattr(cleanup, "put_object", fake_put)
    monkeypatch.setattr(cleanup, "lake_configured", lambda: lake)
    monkeypatch.setattr(cleanup, "subtract_deleted", fake_subtract)
    monkeypatch.setattr(cleanup, "logger", FakeLogger(events))
    monkeypatch.setattr(cleanup, "datetime", _FrozenDatetime)
    monkeypatch.setattr(cleanup, "uuid", SimpleNamespace(uuid4=lambda: SimpleNamespace(hex="abcdef0123456789")))
    monkeypatch.setattr(cleanup.asyncio, "sleep", fake_sleep)
    if batch_size is not None:
        monkeypatch.setattr(cleanup, "BATCH_SIZE", batch_size)

    arguments = {"grace_hours": 168}
    arguments.update(call or {})
    if arguments.get("backup_dir") == "TMP":
        arguments["backup_dir"] = str(tmp_path / "backup")
    try:
        result = asyncio.run(cleanup.purge_irrelevant_posts(**arguments))
        events.append(["result", json.loads(json.dumps(result, default=repr).replace(str(tmp_path), "<tmp>"))])
    except Exception as exc:  # noqa: BLE001 - ghi lại kiểu và nội dung ngoại lệ
        events.append(["raised", f"{type(exc).__name__}: {exc}"])
    backup_dir = tmp_path / "backup"
    if backup_dir.exists():
        events.append(["files", sorted(path.name for path in backup_dir.iterdir())])
        ids_file = backup_dir / "ids.json"
        if ids_file.exists():
            events.append(["ids", ids_file.read_text()])
    return json.loads(json.dumps(events, default=repr).replace(str(tmp_path), "<tmp>"))


SCENARIOS = {
    "dry_run": lambda: {"call": {"dry_run": True}},
    "dry_run_default_grace": lambda: {"call": {"dry_run": True, "grace_hours": None}},
    "negative_grace_clamped": lambda: {"call": {"grace_hours": -5, "dry_run": True}},
    "nothing_to_purge": dict,
    "nothing_to_purge_no_lake": lambda: {"lake": False},
    "refuses_without_backup": lambda: {"not_related": [("a", "tiktok")], "lake": False},
    "not_related_one_batch": lambda: {"not_related": [("a", "tiktok"), ("b", "youtube")]},
    "mixed_groups_two_batches": lambda: {
        "not_related": [("a", "tiktok"), ("b", "tiktok")],
        "uncertain": [("c", "youtube"), ("d", "youtube"), ("e", "tiktok")],
        "batch_size": 2,
        "call": {"batch_pause": 0.5},
    },
    "max_batches_limits_candidates": lambda: {
        "not_related": [("a", "tiktok"), ("b", "tiktok"), ("c", "tiktok")],
        "batch_size": 1,
        "call": {"max_batches": 2, "batch_pause": 0},
    },
    "named_not_related_kept": lambda: {
        "not_related": [("a", "tiktok"), ("b", "tiktok")],
        "named": ["b"],
    },
    "named_uncertain_kept": lambda: {
        "uncertain": [("c", "youtube"), ("d", "youtube")],
        "named": ["c"],
    },
    "all_named_skips_delete": lambda: {
        "not_related": [("a", "tiktok")],
        "uncertain": [("c", "youtube")],
        "named": ["a", "c"],
    },
    "local_backup_with_lake": lambda: {
        "not_related": [("a", "tiktok"), ("b", "tiktok")],
        "call": {"backup_dir": "TMP"},
        "batch_size": 1,
    },
    "local_backup_without_lake": lambda: {
        "not_related": [("a", "tiktok")],
        "lake": False,
        "call": {"backup_dir": "TMP"},
    },
    "subtract_fails_is_logged": lambda: {"not_related": [("a", "tiktok")], "subtract_raises": True},
    "d1_error_propagates": lambda: {"not_related": [("a", "tiktok")], "fail_on": "DELETE FROM comments"},
}

PINS = {
    "all_named_skips_delete": "231b38ae955e8f2c",
    "d1_error_propagates": "3b36d9f815ef111e",
    "dry_run": "01ed88ba513f0c5a",
    "dry_run_default_grace": "97de20a16401121a",
    "local_backup_with_lake": "43ca88b2800e7868",
    "local_backup_without_lake": "0dc30855c24698f5",
    "max_batches_limits_candidates": "e9bd6ec49afd3b02",
    "mixed_groups_two_batches": "56e6bca366ce8ab8",
    "named_not_related_kept": "04fb169af6b2d0df",
    "named_uncertain_kept": "f8f9890ef2f1b23e",
    "negative_grace_clamped": "a7851a6308ac44ad",
    "not_related_one_batch": "53613f91defacc33",
    "nothing_to_purge": "f7cdf3ec7d9ad9c8",
    "nothing_to_purge_no_lake": "f7cdf3ec7d9ad9c8",
    "refuses_without_backup": "bd24b1cc58bc78e1",
    "subtract_fails_is_logged": "b9adc5777307169b",
}


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_purge_pin(name, tmp_path, monkeypatch):
    """Vết của kịch bản phải giống hệt bản chụp từ code gốc."""
    trace = _run(**SCENARIOS[name](), tmp_path=tmp_path, monkeypatch=monkeypatch)
    actual = digest(trace)
    if os.environ.get("PIN_DUMP"):
        print("==", name, actual)
        for event in trace:
            if event[0] in ("sql",) and event[1].startswith("SELECT"):
                continue
            print("  ", json.dumps(event, ensure_ascii=False, default=repr)[:300])
    assert actual == PINS.get(name), f"PIN {name} {actual}\n{trace}"

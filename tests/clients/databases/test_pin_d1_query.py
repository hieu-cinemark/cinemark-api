"""Ghim hành vi d1_query (app/clients/databases/d1.py) cho đợt refactor 5.

HTTP, sqlite local, giờ ngủ giả: mỗi kịch bản ghi lại giá trị trả về / ngoại lệ, mọi request gửi đi (url, tiêu đề đã che, body,
timeout), lần ngủ và log, rồi so mã băm với bản chụp từ code gốc.
"""

import asyncio
import json
import os
import sqlite3

import httpx
import pytest

from app.clients.databases import d1 as d1_client
from app.core.config import settings
from tests.support.pin_helpers import FakeLogger, digest


class _Resp:
    """Phần httpx.Response mà d1_query đọc: status_code, text, json()."""

    def __init__(self, status_code, body):
        self.status_code = status_code
        if isinstance(body, dict):
            self._json = body
            self.text = json.dumps(body)
        else:
            self._json = {}
            self.text = body

    def json(self):
        return self._json


def _ok(rows):
    return _Resp(200, {"success": True, "result": [{"results": rows}]})


def _run(
    *,
    responses=(),
    sql="SELECT 1",
    params=None,
    call=None,
    strict=False,
    mode="remote",
    configured=True,
    database_ids=None,
    local_results=(),
    monkeypatch,
):
    events: list = []
    queue = list(responses)
    local_queue = list(local_results)

    class FakeClient:
        is_closed = False

        async def post(self, url, headers=None, json=None, timeout=None):
            events.append(
                [
                    "post",
                    url,
                    {k: ("<masked>" if k == "Authorization" else v) for k, v in headers.items()},
                    json,
                    timeout,
                ]
            )
            item = queue.pop(0)
            if isinstance(item, Exception):
                raise item
            return item

    async def fake_client():
        return FakeClient()

    async def fake_sleep(seconds):
        events.append(["sleep", seconds])

    def fake_local(query, query_params):
        events.append(["local", query, query_params])
        item = local_queue.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    ids = {"scraper": "db_scraper", "app": "db_app", "config": None}
    ids.update(database_ids or {})
    monkeypatch.setattr(d1_client, "_configured", lambda: configured)
    monkeypatch.setattr(d1_client, "_get_http_client", fake_client)
    monkeypatch.setattr(d1_client, "_run_local_query", fake_local)
    monkeypatch.setattr(d1_client, "_database_id", lambda database: ids.get(database))
    monkeypatch.setattr(d1_client, "_logged_db_target", False)
    monkeypatch.setattr(d1_client.asyncio, "sleep", fake_sleep)
    monkeypatch.setattr(d1_client, "logger", FakeLogger(events))
    monkeypatch.setattr(settings, "db_mode", mode)
    monkeypatch.setattr(settings, "cloudflare_account_id", "acc")
    monkeypatch.setattr(settings, "cloudflare_api_token", "tok")
    monkeypatch.setattr(settings, "local_db_path", "/tmp/pin-local.db")

    async def go():
        if strict:
            with d1_client.d1_strict():
                return await d1_client.d1_query(sql, params, **(call or {}))
        return await d1_client.d1_query(sql, params, **(call or {}))

    try:
        events.append(["result", asyncio.run(go())])
    except Exception as exc:  # noqa: BLE001 - ghi lại kiểu ngoại lệ
        events.append(["raised", f"{type(exc).__name__}: {exc}"])
    events.append(["left", len(queue), len(local_queue)])
    return events


_STORAGE = {"success": False, "errors": [{"code": 7429, "message": "storage reset"}]}
_TIMEOUT = httpx.ReadTimeout("slow")

SCENARIOS = {
    "not_configured": lambda: {"configured": False},
    "not_configured_strict": lambda: {"configured": False, "strict": True},
    "database_app_missing_id": lambda: {"call": {"database": "config"}},
    "database_app_missing_id_strict": lambda: {"call": {"database": "config"}, "strict": True},
    "database_app_ok": lambda: {"call": {"database": "app"}, "responses": [_ok([{"a": 1}])]},
    "remote_ok_rows": lambda: {"responses": [_ok([{"a": 1}, {"a": 2}])], "params": [1, "x"]},
    "remote_ok_empty_result_list": lambda: {"responses": [_Resp(200, {"success": True, "result": []})]},
    "remote_ok_result_missing_key": lambda: {"responses": [_Resp(200, {"success": True, "result": [{}]})]},
    "remote_ok_custom_timeout": lambda: {"responses": [_ok([])], "call": {"timeout": 60.0}},
    "remote_success_false": lambda: {"responses": [_Resp(200, {"success": False, "errors": ["bad"]})]},
    "remote_success_false_quiet": lambda: {
        "responses": [_Resp(200, {"success": False, "errors": ["bad"]})],
        "call": {"quiet": True},
    },
    "remote_success_false_strict": lambda: {
        "responses": [_Resp(200, {"success": False, "errors": ["bad"]})],
        "strict": True,
    },
    "http_400_plain_sql_error": lambda: {"responses": [_Resp(400, "SQLITE_ERROR: no such column")]},
    "http_400_plain_strict": lambda: {"responses": [_Resp(400, "SQLITE_ERROR: no such column")], "strict": True},
    "http_400_plain_quiet": lambda: {"responses": [_Resp(400, "duplicate column")], "call": {"quiet": True}},
    "http_400_transient_strict": lambda: {"responses": [_Resp(400, "D1 DB is Overloaded")], "strict": True},
    "http_400_transient_default": lambda: {"responses": [_Resp(400, "network connection lost")]},
    "http_500_default": lambda: {"responses": [_Resp(500, "oops")]},
    "http_500_strict": lambda: {"responses": [_Resp(500, "oops")], "strict": True},
    "http_401_quiet_strict": lambda: {"responses": [_Resp(401, "nope")], "strict": True, "call": {"quiet": True}},
    "storage_429_then_ok": lambda: {
        "responses": [_Resp(429, json.dumps(_STORAGE)), _Resp(429, "7429"), _ok([{"z": 1}])]
    },
    "storage_429_exhausted": lambda: {"responses": [_Resp(429, "7429 reset")] * 5},
    "storage_429_exhausted_strict": lambda: {"responses": [_Resp(429, "7429 reset")] * 5, "strict": True},
    "storage_429_exhausted_quiet": lambda: {
        "responses": [_Resp(429, "7429 reset")] * 3,
        "call": {"quiet": True, "max_retries": 2},
    },
    "storage_429_max_retries_zero": lambda: {"responses": [_Resp(429, "7429")], "call": {"max_retries": 0}},
    "storage_429_backoff_cap": lambda: {
        "responses": [_Resp(429, "7429")] * 7,
        "call": {"max_retries": 6},
    },
    "rate_limit_429_not_retried": lambda: {"responses": [_Resp(429, "slow down")]},
    "rate_limit_429_strict": lambda: {"responses": [_Resp(429, "slow down")], "strict": True},
    "read_timeout_retried_then_ok": lambda: {"responses": [_TIMEOUT, httpx.ReadTimeout("again"), _ok([{"r": 1}])]},
    "read_timeout_exhausted": lambda: {"responses": [_TIMEOUT, _TIMEOUT, _TIMEOUT]},
    "read_timeout_with_cte_retried": lambda: {
        "responses": [_TIMEOUT, _ok([])],
        "sql": "  with x as (select 1) select * from x",
    },
    "write_timeout_not_retried": lambda: {"responses": [_TIMEOUT], "sql": "UPDATE t SET a=1"},
    "write_timeout_strict": lambda: {"responses": [_TIMEOUT], "sql": "DELETE FROM t", "strict": True},
    "connect_error_default": lambda: {"responses": [httpx.ConnectError("down")]},
    "connect_error_strict": lambda: {"responses": [httpx.ConnectError("down")], "strict": True},
    "connect_error_quiet": lambda: {"responses": [httpx.ConnectError("down")], "call": {"quiet": True}},
    "local_ok": lambda: {"mode": "local", "local_results": [[{"a": 1}]]},
    "local_ok_logs_target_once": lambda: {"mode": "local", "local_results": [[]], "params": [1]},
    "local_sqlite_error": lambda: {"mode": "local", "local_results": [sqlite3.IntegrityError("dup")]},
    "local_sqlite_error_quiet": lambda: {
        "mode": "local",
        "local_results": [sqlite3.IntegrityError("dup")],
        "call": {"quiet": True},
    },
    "local_locked_default": lambda: {
        "mode": "local",
        "local_results": [sqlite3.OperationalError("database is locked")],
    },
    "local_locked_strict": lambda: {
        "mode": "local",
        "local_results": [sqlite3.OperationalError("database is locked")],
        "strict": True,
    },
    "local_busy_strict_quiet": lambda: {
        "mode": "local",
        "local_results": [sqlite3.OperationalError("database table is busy")],
        "strict": True,
        "call": {"quiet": True},
    },
    "local_operational_other_strict": lambda: {
        "mode": "local",
        "local_results": [sqlite3.OperationalError("no such table")],
        "strict": True,
    },
    "local_index_error": lambda: {"mode": "local", "local_results": [IndexError("x")]},
    "local_mode_other_database_goes_remote": lambda: {
        "mode": "local",
        "call": {"database": "app"},
        "responses": [_ok([{"k": 1}])],
    },
}

PINS = {
    "connect_error_default": "7f9b212b8f00e65f",
    "connect_error_quiet": "fc10b3f4e3964deb",
    "connect_error_strict": "5bc9094975105f12",
    "database_app_missing_id": "7f22645270b3d9ba",
    "database_app_missing_id_strict": "e31b4fed702116ff",
    "database_app_ok": "654fde269f61411d",
    "http_400_plain_quiet": "fc10b3f4e3964deb",
    "http_400_plain_sql_error": "edeb6f2601a626ce",
    "http_400_plain_strict": "edeb6f2601a626ce",
    "http_400_transient_default": "a6cbfb2ded6b82e9",
    "http_400_transient_strict": "d14f5a9f9b9edeca",
    "http_401_quiet_strict": "498689ae42bb1e52",
    "http_500_default": "299e263b4e4fdb25",
    "http_500_strict": "8e37dcaa4ce005a8",
    "local_busy_strict_quiet": "94aac26b26b2e915",
    "local_index_error": "3408a71c90a6410a",
    "local_locked_default": "81c93ff2e99ded6e",
    "local_locked_strict": "582be7c641a9bd94",
    "local_mode_other_database_goes_remote": "9abe0ed15007f2d5",
    "local_ok": "92a669fc4387978d",
    "local_ok_logs_target_once": "f509dc14f109dc8d",
    "local_operational_other_strict": "9bf2b964fc0c7c3a",
    "local_sqlite_error": "59c8b0be4c380367",
    "local_sqlite_error_quiet": "5872e2740022e79b",
    "not_configured": "7f22645270b3d9ba",
    "not_configured_strict": "63139344eb694088",
    "rate_limit_429_not_retried": "e9d970fef30819c0",
    "rate_limit_429_strict": "9e377b49d838d02b",
    "read_timeout_exhausted": "225e1f22adae6964",
    "read_timeout_retried_then_ok": "4dc0983192e54038",
    "read_timeout_with_cte_retried": "aef015f6346d38e3",
    "remote_ok_custom_timeout": "1f476f924d52483e",
    "remote_ok_empty_result_list": "1fc6d0cf7f32ac37",
    "remote_ok_result_missing_key": "1fc6d0cf7f32ac37",
    "remote_ok_rows": "cd9942673177c918",
    "remote_success_false": "5cef8552485d92ff",
    "remote_success_false_quiet": "fc10b3f4e3964deb",
    "remote_success_false_strict": "73ad096b374d556a",
    "storage_429_backoff_cap": "37e9e401912f6899",
    "storage_429_exhausted": "8a3221b28a16838e",
    "storage_429_exhausted_quiet": "84f4d751a5ff3c8f",
    "storage_429_exhausted_strict": "16b00c19fbca60e1",
    "storage_429_max_retries_zero": "1e3439fee7942664",
    "storage_429_then_ok": "9106c7e436580f1d",
    "write_timeout_not_retried": "b09ad79d7879f4c8",
    "write_timeout_strict": "413eac19984e6c72",
}


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_d1_query_pin(name, monkeypatch):
    """Vết của kịch bản phải giống hệt bản chụp từ code gốc."""
    trace = _run(**SCENARIOS[name](), monkeypatch=monkeypatch)
    actual = digest(trace)
    if os.environ.get("PIN_DUMP"):
        print("==", name, actual)
        for event in trace:
            print("  ", json.dumps(event, ensure_ascii=False, default=repr)[:260])
    assert actual == PINS.get(name), f"PIN {name} {actual}\n{trace}"

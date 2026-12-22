"""Đọc quyết định đã ghi: lỗi D1 phải dừng lượt chạy, không được coi như "chưa quyết định gì" (sẽ hỏi AI lại tất cả)."""

from __future__ import annotations

import asyncio

import pytest

from app.clients.databases.d1 import D1Unavailable
from app.services.crawl.sources import source_pages
from app.services.discovery import query_discovery


def _d1_returns(monkeypatch, module, value):
    async def fake_exec(stmt, **kwargs):
        return value

    monkeypatch.setattr(module, "d1_exec", fake_exec)


def test_load_decisions_aborts_when_read_fails(monkeypatch):
    _d1_returns(monkeypatch, query_discovery, None)

    with pytest.raises(D1Unavailable):
        asyncio.run(query_discovery._load_decisions())


def test_load_decisions_empty_table_is_fine(monkeypatch):
    _d1_returns(monkeypatch, query_discovery, [])

    assert asyncio.run(query_discovery._load_decisions()) == []


def test_decided_urls_aborts_when_read_fails(monkeypatch):
    _d1_returns(monkeypatch, source_pages, None)

    with pytest.raises(D1Unavailable):
        asyncio.run(source_pages._decided_urls())


def test_decided_urls_dashboard_mode_stays_lenient(monkeypatch):
    _d1_returns(monkeypatch, source_pages, None)

    assert asyncio.run(source_pages._decided_urls(strict=False)) == set()

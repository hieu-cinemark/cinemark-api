"""Ghim hành vi của các module từng tự khai bảng / tự CREATE bảng và nay dùng bảng sinh ra (generated_tables.py): câu SQL gửi đi
vẫn đúng, không còn DDL, bảng trỏ đúng database D1."""

import asyncio
import re

import pytest

from app.repositories.d1 import generated_tables
from app.repositories.d1 import tables as shared_tables
from app.repositories.d1.sql import compile_sql
from app.services.authors import author_classify
from app.services.crawl.posts import comment_value
from app.services.crawl.sources import priority_channels
from app.services.ops import ai_runtime_sync
from app.services.reports import report_schedule
from tests.support.paths import REPO_ROOT

ROOT = REPO_ROOT

# Ngoại lệ có chủ đích còn giữ DDL: hai script dưới đây ghi vào file SQLite cục bộ (embedding), không phải D1.
DDL_ALLOWED = {
    "scripts/jobs/embed_comments.py",
    "scripts/jobs/load_qdrant.py",
}
DDL_PATTERN = re.compile(r"\b(CREATE\s+(UNIQUE\s+)?(TABLE|INDEX)|ALTER\s+TABLE|DROP\s+(TABLE|INDEX))\b", re.IGNORECASE)


class FakeD1:
    """d1_exec giả: ghi lại (sql, tham số, kwargs) và trả lời theo hàng đợi."""

    def __init__(self, *answers):
        self.calls: list[tuple[str, list, dict]] = []
        self.answers = list(answers)

    async def __call__(self, stmt, **kwargs):
        sql, params = compile_sql(stmt)
        self.calls.append((sql, params, kwargs))
        if self.answers:
            return self.answers.pop(0)
        return []


def test_no_runtime_ddl_outside_allowed_files():
    offenders = []
    for folder in ("app", "scripts"):
        for path in sorted((ROOT / folder).rglob("*.py")):
            relative = path.relative_to(ROOT).as_posix()
            if relative in DDL_ALLOWED or relative == "app/repositories/d1/generated_tables.py":
                continue
            for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
                stripped = line.strip()
                if stripped.startswith("#"):
                    continue
                if DDL_PATTERN.search(line):
                    offenders.append(f"{relative}:{number}")
    assert not offenders, f"DDL trong mã runtime (Python không CREATE/ALTER D1): {offenders}"


@pytest.mark.parametrize(
    ("alias", "database"),
    [
        ("author_classifications", "app"),
        ("author_ai_review", "app"),
        ("author_ai_state", "app"),
        ("ai_settings", "config"),
        ("ai_providers", "config"),
        ("proxy_settings", "config"),
        ("platform_accounts", "config"),
        ("filter_keywords", "config"),
        ("cleanup_run_history", "config"),
        ("report_schedules", "scraper"),
        ("priority_channels", "scraper"),
        ("source_pages", "scraper"),
        ("tracked_posts", "scraper"),
        ("movie_comment_hourly", "scraper"),
        ("stats_platform_daily", "scraper"),
    ],
)
def test_shared_alias_points_to_generated_table_in_expected_database(alias, database):
    table = getattr(shared_tables, alias)
    assert table is getattr(generated_tables, alias)
    assert generated_tables.database_of(table) == database


def test_report_schedule_reads_future_dates_and_claims_due_rows(monkeypatch):
    fake = FakeD1([{"movie_id": "m1"}], [{"movie_id": "m2", "last_run_for": "2026-12-01"}], [], [])
    monkeypatch.setattr(report_schedule, "d1_exec", fake)

    assert asyncio.run(report_schedule.future_scheduled_movie_ids()) == {"m1"}
    sql, _, kwargs = fake.calls[0]
    assert sql.startswith("SELECT report_schedules.movie_id")
    assert "report_schedules.next_report_date > ?" in sql
    assert kwargs == {"quiet": True}

    async def fake_report(movie):
        return "ok"

    async def fake_movie(movie_id):
        return {"id": movie_id}

    monkeypatch.setattr("app.services.reports.social_topic.generate_report_for_movie", fake_report)
    monkeypatch.setattr("app.services.reports.social_topic.get_movie_for_report", fake_movie)
    assert asyncio.run(report_schedule.run_due_reports()) == 1
    claim_sql = fake.calls[1][0]
    assert claim_sql.startswith("UPDATE report_schedules SET")
    assert "last_run_for=report_schedules.next_report_date" in claim_sql
    assert "next_report_date=?" in claim_sql
    assert claim_sql.endswith("RETURNING movie_id, last_run_for")
    assert "coalesce(report_schedules.next_report_time, ?) <= ?" in claim_sql
    done_sql, done_params, _ = fake.calls[2]
    assert done_sql.startswith("UPDATE report_schedules SET")
    assert "last_result=?" in done_sql
    assert "ok" in done_params
    assert done_params[-1] == "m2"
    assert not [call for call in fake.calls if call[0].lstrip().upper().startswith(("CREATE", "ALTER"))]


def test_priority_channels_without_pending_rows_does_nothing_else(monkeypatch):
    fake = FakeD1([])
    monkeypatch.setattr(priority_channels, "d1_exec", fake)
    assert asyncio.run(priority_channels.process_pending()) == {"pending": 0}
    assert len(fake.calls) == 1
    sql, params, _ = fake.calls[0]
    assert "FROM priority_channels" in sql
    assert "priority_channels.crawled_at IS NULL" in sql
    assert "ORDER BY priority_channels.requested_at" in sql
    assert params[0] == "tiktok"


def test_priority_channels_marks_crawled_rows(monkeypatch):
    fake = FakeD1([{"platform": "tiktok", "handle": "abc"}], [])
    monkeypatch.setattr(priority_channels, "d1_exec", fake)

    async def fake_refresh(handles):
        return 1

    monkeypatch.setattr("app.services.crawl.sources.channel_profiles.refresh_tiktok_handles", fake_refresh)
    assert asyncio.run(priority_channels.process_pending()) == {"processed": 1}
    sql, params, _ = fake.calls[1]
    assert sql.startswith("UPDATE priority_channels SET crawled_at=?, result=?")
    assert params[-2:] == ["tiktok", "abc"]


def test_comment_value_load_scores(monkeypatch):
    fake = FakeD1([{"post_id": "p1", "score": 80}, {"post_id": "p2", "score": "15"}])
    monkeypatch.setattr(comment_value, "d1_exec", fake)
    assert asyncio.run(comment_value.load_scores([])) == {}
    assert fake.calls == []
    assert asyncio.run(comment_value.load_scores(["p1", "p2"])) == {"p1": 80, "p2": 15}
    sql, _, kwargs = fake.calls[0]
    assert sql.startswith("SELECT post_comment_value.post_id, post_comment_value.score")
    assert "json_each" in sql
    assert kwargs == {"quiet": True}


def test_ai_runtime_sync_copies_providers_without_creating_table(monkeypatch):
    fake = FakeD1([])
    inserted: list[tuple[str, list]] = []

    async def fake_active():
        return "bee"

    async def fake_providers():
        return [
            {"key": "bee", "base_url": "https://bee", "api_key": "k", "model": "m"},
            {"key": "empty", "base_url": ""},
        ]

    async def fake_insert_many(table, rows, **kwargs):
        inserted.append((table.name, rows))
        return True

    monkeypatch.setattr(ai_runtime_sync, "active_provider_key", fake_active)
    monkeypatch.setattr(ai_runtime_sync, "list_ai_providers", fake_providers)
    monkeypatch.setattr(ai_runtime_sync, "d1_insert_many", fake_insert_many)
    monkeypatch.setattr(ai_runtime_sync, "d1_exec", fake)
    assert asyncio.run(ai_runtime_sync.sync_ai_runtime()) == 1
    name, rows = inserted[0]
    assert name == "ai_runtime"
    assert rows[0]["key"] == "bee"
    assert rows[0]["active"] == 1
    assert rows[0]["chat_path"] == "/chat/completions"
    assert rows[0]["api_key"] == "k"
    delete_sql, delete_params, _ = fake.calls[0]
    assert delete_sql.startswith("DELETE FROM ai_runtime WHERE")
    assert "NOT IN" in delete_sql
    assert delete_params == ["bee"]


def test_author_classify_reads_labelled_handles_from_app_database(monkeypatch):
    fake = FakeD1([{"handle": "a"}, {"handle": "b"}])
    monkeypatch.setattr(author_classify, "d1_exec", fake)
    monkeypatch.setattr(author_classify, "_tiers_cache", None)
    assert asyncio.run(author_classify._classified_handles()) == {"a", "b"}
    sql, _, kwargs = fake.calls[0]
    assert sql.startswith("SELECT author_classifications.handle")
    assert kwargs["database"] == "app"
    # Lần hai đọc từ cache, không gọi D1 nữa.
    assert asyncio.run(author_classify._classified_handles()) == {"a", "b"}
    assert len(fake.calls) == 1
    monkeypatch.setattr(author_classify, "_tiers_cache", None)

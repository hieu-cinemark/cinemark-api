"""Test scripts/jobs/cinesense_label.py: chọn dòng (cửa sổ, nhãn, '+' chặn index), ánh xạ nhãn -> DB, không ghi đè luật,
clamp giai đoạn, dry-run không ghi."""

import argparse
import asyncio
import json
from datetime import UTC, datetime
from typing import Any

import pytest
from sqlalchemy.dialects import sqlite

from scripts.jobs import cinesense_label as job

STARTS = {"m1": datetime(2026, 11, 5, 17, tzinfo=UTC), "m_none": None}


def _result(sent: str = "pos", stage: str = "khac", neg: str = "none") -> dict[str, dict[str, float]]:
    def one_hot(labels: list[str], winner: str) -> dict[str, float]:
        return {label: (0.9 if label == winner else 0.1 / (len(labels) - 1)) for label in labels}

    return {
        "sent": one_hot(["pos", "neu", "neg", "irr"], sent),
        "stage": one_hot(["hong", "da_xem", "khac"], stage),
        "neg": one_hot(["none", "phim", "nguoi", "cai_nhau", "rap"], neg),
    }


def _comment(**extra: Any) -> dict[str, Any]:
    row = {
        "id": "c1",
        "message": "phim hay",
        "posted_at": "2026-11-10T05:00:00+00:00",
        "movie_id": "m1",
        "stage_source": None,
    }
    row.update(extra)
    return row


def test_sentiment_mapping_and_confidence():
    assert job.build_update(_comment(), _result("pos"), STARTS, is_comment=True)["s"] == "positive"
    assert job.build_update(_comment(), _result("neu"), STARTS, is_comment=True)["s"] == "neutral"
    update = job.build_update(_comment(), _result("neg"), STARTS, is_comment=True)
    assert update["s"] == "negative"
    assert update["c"] == 0.9
    assert update["src"] == "cinesense"


def test_irr_becomes_neutral_with_p_irr():
    update = job.build_update(_comment(), _result("irr"), STARTS, is_comment=True)
    assert update["s"] == "neutral"
    assert update["c"] == 0.9


@pytest.mark.parametrize(
    ("neg", "expected"),
    [("phim", "film"), ("nguoi", "crew"), ("cai_nhau", "argument"), ("rap", None), ("none", None)],
)
def test_negative_target_only_when_negative(neg, expected):
    update = job.build_update(_comment(), _result("neg", neg=neg), STARTS, is_comment=True)
    assert update["nt"] == expected


def test_negative_target_null_when_not_negative():
    update = job.build_update(_comment(), _result("pos", neg="phim"), STARTS, is_comment=True)
    assert update["nt"] is None


def test_stage_clamped_before_premiere_and_kept_after():
    before = _comment(posted_at="2026-11-01T05:00:00+00:00")
    assert job.build_update(before, _result(stage="da_xem"), STARTS, is_comment=True)["st"] == "khac"
    assert job.build_update(_comment(), _result(stage="da_xem"), STARTS, is_comment=True)["st"] == "da_xem"
    # Phim không có ngày nào: không thể đã xem.
    no_date = _comment(movie_id="m_none")
    assert job.build_update(no_date, _result(stage="da_xem"), STARTS, is_comment=True)["st"] == "khac"
    assert job.build_update(_comment(), _result(stage="hong"), STARTS, is_comment=True)["st"] == "hong"


def test_rule_stage_is_not_overwritten():
    update = job.build_update(_comment(stage_source="rule"), _result(stage="da_xem"), STARTS, is_comment=True)
    assert update["st"] is None
    assert update["ss"] == "rule"
    model_update = job.build_update(_comment(), _result(), STARTS, is_comment=True)
    assert model_update["ss"] == "model"


def test_post_update_has_no_comment_columns():
    update = job.build_update(
        {"id": "p1", "movie_id": "m1", "posted_at": None}, _result("neg"), STARTS, is_comment=False
    )
    assert "ss" not in update
    assert "nt" not in update
    assert update["s"] == "negative"


def test_rule_update_keeps_existing_stage():
    keep = job.build_rule_update({"id": "c1", "message": "@Lan Anh", "audience_stage": "dang_hong"}, "neutral")
    assert keep["st"] is None
    assert keep["src"] == "rule"
    assert keep["ss"] == "rule"
    fill = job.build_rule_update({"id": "c1", "message": "@Lan Anh", "audience_stage": None}, "neutral")
    assert fill["st"] == "hong"


def _sql(stmt: Any) -> str:
    return str(stmt.compile(dialect=sqlite.dialect(), compile_kwargs={"literal_binds": True}))


def test_comment_select_default_uses_plus_guard_and_window():
    sql = _sql(
        job.comments_select_stmt(300, ("2026-11-10T00:00:00+00:00", "c9"), "2026-11-09T00:00:00+00:00", relabel=False)
    )
    assert "+c.sentiment IS NULL" in sql
    assert "c.scraped_at >= '2026-11-09T00:00:00+00:00'" in sql
    assert "c.scraped_at < '2026-11-10T00:00:00+00:00'" in sql
    assert "ORDER BY c.scraped_at DESC, c.id DESC" in sql
    assert "substr(p.content, 1, 150)" in sql
    assert "LEFT OUTER JOIN movies AS m" in sql


def test_comment_select_relabel_only_model_sources():
    sql = _sql(job.comments_select_stmt(300, None, "2026-11-09T00:00:00+00:00", relabel=True))
    assert "+c.sentiment_source IN ('visobert', 'cinesense') OR +c.sentiment_source IS NULL" in sql
    assert "'rule'" not in sql


def test_posts_select_uses_relevant_post_filter():
    sql = _sql(job.posts_select_stmt(300, None, "2026-11-09T00:00:00+00:00", relabel=False))
    assert "+p.sentiment IS NULL" in sql
    assert "p.relevance_label = 'related'" in sql
    assert "length(trim(p.content))" in sql


class _FakeModel:
    def __init__(self) -> None:
        self.seen: list[list[dict[str, Any]]] = []

    def predict_batch(self, rows: list[dict[str, Any]]) -> list[dict[str, dict[str, float]]]:
        self.seen.append(rows)
        out = []
        for row in rows:
            if "chê" in row["text"]:
                out.append(_result("neg", stage="da_xem", neg="phim"))
            else:
                out.append(_result("pos", stage="hong"))
        return out


def _args(**extra: Any) -> argparse.Namespace:
    values = {
        "days": 0.25,
        "limit": None,
        "relabel": False,
        "target": "comments",
        "batch_size": 8,
        "dry_run": False,
        "save_concurrency": 2,
    }
    values.update(extra)
    return argparse.Namespace(**values)


def _patch(monkeypatch, pages, saved, queries):
    async def fake_exec(stmt, **_kwargs):
        queries.append(_sql(stmt))
        return pages.pop(0)

    async def fake_query(sql, params=None, **_kwargs):
        saved.append((sql, json.loads(params[0])))
        return []

    async def no_sleep(_seconds):
        return None

    monkeypatch.setattr(job, "d1_exec", fake_exec)
    monkeypatch.setattr(job, "d1_query", fake_query)
    monkeypatch.setattr(job.asyncio, "sleep", no_sleep)


def _comment_pages() -> list[list[dict[str, Any]]]:
    return [
        [
            _comment(id="c1", message="phim hay quá", scraped_at="s3", context="bài gốc", film="Mai"),
            _comment(id="c2", message="chê phim dở", scraped_at="s2", context="", film="Mai"),
            # Chỉ tag: nhãn luật, không chạy model.
            _comment(id="c3", message="@Lan Anh", scraped_at="s1", audience_stage=None),
        ],
        [],
    ]


def test_run_target_saves_labels_once(monkeypatch):
    saved: list[Any] = []
    queries: list[str] = []
    _patch(monkeypatch, _comment_pages(), saved, queries)
    model = _FakeModel()

    totals = asyncio.run(job.run_target("comments", model, STARTS, _args()))

    assert len(saved) == 1
    sql, payload = saved[0]
    assert "UPDATE comments SET" in sql
    assert "+comments.sentiment IS NULL" in sql
    assert "negative_target = j.nt" in sql
    by_id = {item["id"]: item for item in payload}
    assert by_id["c1"]["s"] == "positive"
    assert by_id["c1"]["nt"] is None
    assert by_id["c2"]["s"] == "negative"
    assert by_id["c2"]["nt"] == "film"
    assert by_id["c3"]["src"] == "rule"
    assert totals["saved"] == 3
    assert totals["rule"] == 1
    # Model chỉ nhận 2 dòng không phải luật, đúng cấu trúc đầu vào.
    assert [row["text"] for row in model.seen[0]] == ["phim hay quá", "chê phim dở"]
    assert model.seen[0][0] == {"type": "comment", "film": "Mai", "text": "phim hay quá", "context": "bài gốc"}
    assert "+c.sentiment IS NULL" in queries[0]


def test_dry_run_does_not_write(monkeypatch):
    saved: list[Any] = []
    _patch(monkeypatch, _comment_pages(), saved, [])

    asyncio.run(job.run_target("comments", _FakeModel(), STARTS, _args(dry_run=True)))

    assert saved == []


def test_relabel_save_guard_keeps_rule_and_ai_labels(monkeypatch):
    saved: list[Any] = []
    _patch(monkeypatch, _comment_pages(), saved, [])

    asyncio.run(job.run_target("comments", _FakeModel(), STARTS, _args(relabel=True)))

    sql = saved[0][0]
    assert "+comments.sentiment_source IN ('visobert', 'cinesense') OR +comments.sentiment_source IS NULL" in sql
    assert "'rule'" not in sql


def test_posts_save_has_no_comment_columns(monkeypatch):
    saved: list[Any] = []
    pages = [
        [
            {
                "id": "p1",
                "message": "trailer hay",
                "scraped_at": "s1",
                "posted_at": None,
                "movie_id": "m1",
                "film": "Mai",
            }
        ],
        [],
    ]
    _patch(monkeypatch, pages, saved, [])
    model = _FakeModel()

    asyncio.run(job.run_target("posts", model, STARTS, _args(target="posts")))

    sql, payload = saved[0]
    assert sql.startswith("UPDATE posts SET")
    assert "negative_target" not in sql
    assert "stage_source" not in sql
    assert model.seen[0][0]["type"] == "post"
    assert payload[0]["s"] == "positive"
    assert payload[0]["st"] == "hong"


def test_limit_caps_rows(monkeypatch):
    saved: list[Any] = []
    queries: list[str] = []
    pages = [[_comment(id="c1", scraped_at="s1", context="", film="")], [_comment(id="c2", scraped_at="s0")]]
    _patch(monkeypatch, pages, saved, queries)

    totals = asyncio.run(job.run_target("comments", _FakeModel(), STARTS, _args(limit=1)))

    assert totals["selected"] == 1
    assert len(queries) == 1
    assert "LIMIT 1" in queries[0]


def test_relabel_requires_days_or_limit():
    with pytest.raises(SystemExit):
        job.parse_args(["--relabel", "--days", "0"])


def test_post_negative_needs_high_confidence() -> None:
    """Bài viết chỉ thành tiêu cực khi p(neg) >= ngưỡng; dưới ngưỡng lấy nhãn cao nhất còn lại. Bình luận không đổi."""
    post = {"id": "p1", "posted_at": "2026-11-10T05:00:00+00:00", "movie_id": "m1"}
    weak = _result("neg")
    weak["sent"] = {
        "pos": 0.05,
        "neu": 0.25,
        "neg": 0.6,
        "irr": 0.1,
    }
    strong = _result("neg")
    strong["sent"] = {
        "pos": 0.02,
        "neu": 0.05,
        "neg": 0.92,
        "irr": 0.01,
    }

    weak_update = job.build_update(post, weak, STARTS, is_comment=False)
    assert weak_update["s"] == "neutral"
    assert weak_update["c"] == 0.25
    assert job.build_update(post, strong, STARTS, is_comment=False)["s"] == "negative"
    assert job.build_update(_comment(), weak, STARTS, is_comment=True)["s"] == "negative"

"""Crawl lại bài đã có không được hạ nhãn độ liên quan từ job gán lại / khôi phục tay (persist_post nhánh UPDATE), job gán lại
hạ not_related -> uncertain khi bài nêu đủ tên phim, và phim Huyết Thống không còn là phim "chặt"."""

import asyncio
import sqlite3

from app.core.config import settings
from app.repositories.d1.posts import posts as posts_module
from app.repositories.d1.sql import compile_sql
from app.repositories.d1.tables import posts
from app.repositories.stats import summary
from app.services.relevance.decide import final_relevance
from scripts.jobs import relabel_post_relevance as relabel_job

LONG_TEXT = "Hôm qua đi xem Huyết Thống ở rạp, phim hay lắm mọi người nên đi xem nhé"
ENGAGEMENT = ("like_count", "reply_count", "repost_count", "quote_count", "reshare_count", "view_count")


def _recrawl(monkeypatch, row: dict, call: dict) -> dict:
    """Chạy persist_post nhánh UPDATE với SQL thật trên SQLite trong bộ nhớ, trả về dòng sau khi cập nhật."""
    connection = sqlite3.connect(":memory:")
    connection.row_factory = sqlite3.Row
    connection.execute(
        "CREATE TABLE posts (id TEXT, platform TEXT, external_id TEXT, url TEXT, author TEXT, content TEXT, media_json TEXT,"
        " like_count INT, reply_count INT, repost_count INT, quote_count INT, reshare_count INT, view_count INT,"
        " posted_at TEXT, scraped_at TEXT, raw_json TEXT, keyword_match INT, relevance_label TEXT,"
        " relevance_confidence REAL, relevance_labeled_at TEXT, reactions_json TEXT, collect_count INT)"
    )
    connection.execute(
        "INSERT INTO posts (id, platform, external_id, keyword_match, relevance_label, relevance_confidence,"
        " relevance_labeled_at) VALUES ('p1', 'facebook', 'e1', ?, ?, ?, 'old')",
        (row["keyword_match"], row["label"], row["confidence"]),
    )
    existing = {"id": "p1", **{field: 0 for field in ENGAGEMENT}}
    statements: list[str] = []

    async def fake_exec(stmt, **kwargs):
        sql, params = compile_sql(stmt)
        if sql.startswith("SELECT"):
            return [existing]
        statements.append(sql)
        connection.execute(sql, params)
        return []

    async def no_op(*args, **kwargs):
        return None

    monkeypatch.setattr(posts_module, "d1_exec", fake_exec)
    monkeypatch.setattr(posts_module, "_snapshot", no_op)
    monkeypatch.setattr(posts_module, "_save_transcript", no_op)
    monkeypatch.setattr(posts_module, "_configured", lambda: True)
    monkeypatch.setattr(posts_module, "registered_platforms", lambda: ("facebook",))
    monkeypatch.setattr(summary, "record_post", no_op)
    arguments = {
        "movie_id": "m1",
        "keyword_id": "k1",
        "keyword": "Huyết Thống",
        "platform": "facebook",
        "draft": {"external_id": "e1", "content": LONG_TEXT, "url": "u"},
    }
    arguments.update(call)

    assert asyncio.run(posts_module.post_repo.persist_post(**arguments)) is True
    assert len(statements) == 1  # đúng một câu UPDATE, không đọc/ghi thêm

    result = connection.execute("SELECT keyword_match, relevance_label, relevance_confidence FROM posts").fetchone()

    return dict(result)


RULE_UNCERTAIN = {"ai_relevant": False, "relevance_label": "uncertain", "relevance_confidence": None}


def test_recrawl_keeps_related_from_relabel_job(monkeypatch):
    row = {"keyword_match": 1, "label": "related", "confidence": 0.99}

    assert _recrawl(monkeypatch, row, RULE_UNCERTAIN) == {
        "keyword_match": 1,
        "relevance_label": "related",
        "relevance_confidence": 0.99,
    }


def test_recrawl_keeps_related_without_confidence(monkeypatch):
    row = {"keyword_match": 1, "label": "related", "confidence": None}
    result = _recrawl(monkeypatch, row, RULE_UNCERTAIN)

    assert result["relevance_label"] == "related"
    assert result["keyword_match"] == 1


def test_recrawl_keeps_label_with_confidence_against_weak_rule(monkeypatch):
    row = {"keyword_match": 0, "label": "not_related", "confidence": 0.8}

    assert _recrawl(monkeypatch, row, RULE_UNCERTAIN)["relevance_label"] == "not_related"


def test_recrawl_rules_related_upgrades_labeled_row(monkeypatch):
    row = {"keyword_match": 0, "label": "uncertain", "confidence": 0.8}
    call = {"ai_relevant": True, "relevance_label": "related", "relevance_confidence": None}
    result = _recrawl(monkeypatch, row, call)

    assert result["relevance_label"] == "related"
    assert result["keyword_match"] == 1
    assert result["relevance_confidence"] == 0.8


def test_recrawl_hard_rule_still_hides(monkeypatch):
    row = {"keyword_match": 1, "label": "related", "confidence": 0.99}
    call = {"ai_relevant": False, "relevance_label": "not_related", "relevance_confidence": None}
    result = _recrawl(monkeypatch, row, call)

    assert result["relevance_label"] == "not_related"
    assert result["keyword_match"] == 0


def test_recrawl_ai_verdict_still_overrides(monkeypatch):
    row = {"keyword_match": 1, "label": "related", "confidence": 0.99}
    call = {"ai_relevant": False, "relevance_label": "uncertain", "relevance_confidence": 0.6}
    result = _recrawl(monkeypatch, row, call)

    assert result["relevance_label"] == "uncertain"
    assert result["keyword_match"] == 0
    assert result["relevance_confidence"] == 0.6


def test_recrawl_null_label_row_unchanged_behaviour(monkeypatch):
    row = {"keyword_match": 0, "label": None, "confidence": None}
    result = _recrawl(monkeypatch, row, RULE_UNCERTAIN)

    assert result["relevance_label"] == "uncertain"
    assert result["keyword_match"] == 0


def test_recrawl_unconfirmed_uncertain_follows_rules(monkeypatch):
    # Dòng có nhãn từ luật (confidence NULL) và chưa phải related: luật mới vẫn được ghi như trước.
    row = {"keyword_match": 0, "label": "uncertain", "confidence": None}
    call = {"ai_relevant": True, "relevance_label": "related", "relevance_confidence": None}
    result = _recrawl(monkeypatch, row, call)

    assert result["relevance_label"] == "related"
    assert result["keyword_match"] == 1


def test_new_post_insert_unchanged(monkeypatch):
    statements: list[str] = []

    async def fake_exec(stmt, **kwargs):
        sql, _ = compile_sql(stmt)
        statements.append(sql)

        return []

    async def no_op(*args, **kwargs):
        return None

    monkeypatch.setattr(posts_module, "d1_exec", fake_exec)
    monkeypatch.setattr(posts_module, "_snapshot", no_op)
    monkeypatch.setattr(posts_module, "_save_transcript", no_op)
    monkeypatch.setattr(posts_module, "_configured", lambda: True)
    monkeypatch.setattr(posts_module, "registered_platforms", lambda: ("facebook",))
    monkeypatch.setattr(summary, "record_post", no_op)
    draft = {"external_id": "e1", "content": LONG_TEXT}
    ok = asyncio.run(
        posts_module.post_repo.persist_post(
            movie_id="m1", keyword_id="k1", keyword="Huyết Thống", platform="facebook", draft=draft, **RULE_UNCERTAIN
        )
    )

    assert ok is True
    assert statements[1].startswith("INSERT INTO posts")
    assert "CASE" not in statements[1]


def test_post_metric_columns_insert_and_recrawl_keep_old_value(monkeypatch):
    connection = sqlite3.connect(":memory:")
    columns = [column.name for column in posts.columns]
    connection.execute(f"CREATE TABLE posts ({', '.join(columns)})")

    async def fake_exec(stmt, **kwargs):
        sql, params = compile_sql(stmt)
        cursor = connection.execute(sql, params)

        if cursor.description is None:
            return []
        names = [item[0] for item in cursor.description]

        return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]

    async def no_op(*args, **kwargs):
        return None

    monkeypatch.setattr(posts_module, "d1_exec", fake_exec)
    monkeypatch.setattr(posts_module, "_snapshot", no_op)
    monkeypatch.setattr(posts_module, "_save_transcript", no_op)
    monkeypatch.setattr(posts_module, "_configured", lambda: True)
    monkeypatch.setattr(posts_module, "registered_platforms", lambda: ("tiktok",))
    monkeypatch.setattr(summary, "record_post", no_op)

    def persist(raw):
        draft = {"external_id": "e1", "content": LONG_TEXT, "raw": raw}
        ok = asyncio.run(
            posts_module.post_repo.persist_post(
                movie_id="m1", keyword_id="k1", keyword="Huyết Thống", platform="tiktok", draft=draft, **RULE_UNCERTAIN
            )
        )
        assert ok is True

        return connection.execute("SELECT reactions_json, collect_count FROM posts").fetchall()

    assert persist({"reactions": {"like": 1}, "collect_count": 5}) == [('{"like":1}', 5)]
    assert persist({"author_name": "a"}) == [('{"like":1}', 5)]
    assert persist({"reactions": {"like": 2}, "collect_count": 9}) == [('{"like":2}', 9)]


def test_huyet_thong_is_not_strict():
    assert "huyet-thong" not in settings.strict_relevance_movies
    assert settings.is_strict_movie("huyet-thong", "facebook") is False


def test_huyet_thong_cast_post_is_not_no_film_context():
    movie = {
        "title": "Huyết Thống",
        "slug": "huyet-thong",
        "keywords": ["Huyết Thống"],
        "director": "",
        "cast": ["Thu Trang", "Tiến Luật"],
    }
    draft = {"content": "Thu Trang và Tiến Luật xem Huyết Thống cùng khán giả hôm nay #huyetthong"}
    ai_relevant, label, context = final_relevance(
        draft, movie, None, None, platform="facebook", strict=False, has_keyword=True, keyword_text="Huyết Thống"
    )

    assert context != "no_film_context"
    assert ai_relevant is not False or label != "uncertain"


def _relabel_one(monkeypatch, content: str, verdict_label: str) -> list[tuple]:
    written: list[tuple] = []
    movie = {"title": "Dune 3", "slug": "dune-3", "keywords": ["Dune 3"]}

    async def fake_classify(**kwargs):
        return {"label": verdict_label, "confidence": 0.9, "reason": "x"}

    async def fake_write(post_id, label, confidence, keyword_match, dry_run):
        written.append((label, confidence, keyword_match))

    monkeypatch.setattr(relabel_job, "classify_post_relevance", fake_classify)
    monkeypatch.setattr(relabel_job, "_write_label", fake_write)
    row = {
        "id": "p1",
        "movie_id": "m1",
        "platform": "facebook",
        "content": content,
        "posted_at": None,
        "keyword": "Dune 3",
    }
    asyncio.run(relabel_job._relabel(row, {"m1": movie}, [], False))

    return written


def _stub_decide(monkeypatch, second_result, signal: bool) -> list:
    """Lần gọi _decide đầu (chưa có nhãn) trả "chưa kết luận"; lần hai (sau phán quyết model) trả second_result."""
    seen: list = []

    def fake_decide(row, movie, titles, label, confidence, has_keyword):
        seen.append(label)

        if label is None:
            return None, None, None

        return second_result

    monkeypatch.setattr(relabel_job, "_decide", fake_decide)
    monkeypatch.setattr(relabel_job, "names_full_title_signal", lambda *args, **kwargs: signal)

    return seen


def test_relabel_downgrade_then_rules_promote_to_related(monkeypatch):
    seen = _stub_decide(monkeypatch, (True, "related", "full_title"), signal=True)
    written = _relabel_one(monkeypatch, "Dune 3 review sau khi xem ở rạp", "not_related")

    assert seen == [None, "uncertain"]  # not_related đã hạ xuống uncertain trước khi qua luật phim
    assert written == [("related", 0.9, 1)]


def test_relabel_downgrade_without_promotion_keeps_not_related(monkeypatch):
    _stub_decide(monkeypatch, (False, "uncertain", "no_film_context"), signal=True)
    written = _relabel_one(monkeypatch, "Dune 3 review sau khi xem ở rạp", "not_related")

    assert written == [("not_related", 0.9, 0)]


def test_relabel_without_signal_stays_not_related(monkeypatch):
    seen = _stub_decide(monkeypatch, (True, "related", "x"), signal=False)
    written = _relabel_one(monkeypatch, "Hôm nay trời đẹp quá đi dạo công viên nhé", "not_related")

    assert seen == [None]  # không qua luật lần hai
    assert written == [("not_related", 0.9, 0)]

import asyncio
import sqlite3
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy.schema import CreateTable

from app.domain.rollup.helper import vn_days
from app.repositories.d1 import generated_tables as gt
from app.repositories.d1.comments import comment_rollup as cr
from app.repositories.d1.sql import compile_sql


@pytest.fixture
def db(monkeypatch):
    conn = sqlite3.connect(":memory:")
    conn.executescript(
        """
        CREATE TABLE posts (id TEXT PRIMARY KEY, movie_id TEXT, platform TEXT, relevance_label TEXT, keyword_match INTEGER);
        CREATE TABLE comments (id TEXT, post_id TEXT, posted_at TEXT, audience_stage TEXT, sentiment TEXT,
                               sentiment_source TEXT, aspects TEXT);
        INSERT INTO posts VALUES ('p1','m1','tiktok','related',1), ('p2','m1','facebook',NULL,1), ('p3','m2','tiktok','not_related',0);
        ALTER TABLE posts ADD COLUMN trend_post INTEGER NOT NULL DEFAULT 0;
        INSERT INTO comments VALUES
          ('c1','p1','2026-10-28T17:00:00+00:00','da_xem','positive','jev','["dien_xuat:+"]'),
          ('c2','p1','2026-10-29T16:59:59+00:00',NULL,'negative','jev','["dien_xuat:+","kich_ban:-"]'),
          ('c3','p2','2026-10-29T03:00:00+00:00','dang_hong',NULL,NULL,NULL),
          ('c4','p1','2026-10-29T05:00:00+00:00',NULL,'neutral','rule','["x:+"]'),
          ('c5','p3','2026-10-29T05:00:00+00:00',NULL,'positive','jev',NULL),
          ('c6','p1','2026-10-29T17:00:00+00:00',NULL,'positive','jev',NULL);
        ALTER TABLE posts ADD COLUMN posted_at TEXT;
        ALTER TABLE comments ADD COLUMN message TEXT NOT NULL DEFAULT 'chữ';
        ALTER TABLE comments ADD COLUMN parent_external_id TEXT;
        ALTER TABLE comments ADD COLUMN stage_source TEXT;
        ALTER TABLE comments ADD COLUMN first_seen_at TEXT;
        CREATE TABLE movies (id TEXT PRIMARY KEY, released_at TEXT);
        CREATE TABLE movie_measure_settings (movie_id TEXT PRIMARY KEY, premiere_date TEXT);
        INSERT INTO movies VALUES ('m1', '2026-10-30');
        INSERT INTO movie_measure_settings VALUES ('m1', '2026-10-29');
        UPDATE posts SET posted_at = '2026-10-28T20:00:00+00:00' WHERE id = 'p1';
        UPDATE posts SET posted_at = '2026-10-27T20:00:00+00:00' WHERE id = 'p2';
        """
    )

    # Bảng tổng hợp do Drizzle/migration của cinemark tạo trên D1; test dựng bản SQLite tương đương từ bảng sinh ra.
    for table in (
        gt.movie_comment_daily,
        gt.movie_comment_daily_v2,
        gt.movie_aspect_daily,
        gt.movie_comment_group_daily,
    ):
        conn.execute(compile_sql(CreateTable(table))[0])

    async def fake_query(sql, params=None, **_kwargs):
        cur = conn.execute(sql, params or [])
        conn.commit()
        if sql.startswith("PRAGMA"):  # D1 trả dict
            return [{"name": row[1]} for row in cur.fetchall()]
        return cur.fetchall()

    monkeypatch.setattr(cr, "d1_query", fake_query)
    return conn


def test_rebuild_day_counts_one_vn_day_of_relevant_comments(db):
    assert asyncio.run(cr.rebuild_day("2026-10-29"))
    rows = db.execute(
        "SELECT platform, stage, sentiment, meaningful, SUM(n) FROM movie_comment_daily_v2 WHERE day='2026-10-29' "
        "GROUP BY 1, 2, 3, 4 ORDER BY 1, 2, 3"
    ).fetchall()
    # c1 (00:00 VN 29/10) thuộc ngày 29, c6 (00:00 VN 30/10) không; c5 thuộc bài không liên quan.
    assert rows == [
        ("facebook", "dang_hong", "", 1, 1),
        ("tiktok", "", "negative", 1, 1),
        ("tiktok", "", "neutral", 0, 1),
        ("tiktok", "da_xem", "positive", 1, 1),
    ]
    aspects = db.execute("SELECT aspect, n FROM movie_aspect_daily ORDER BY 1").fetchall()
    assert aspects == [("dien_xuat:+", 2), ("kich_ban:-", 1)]  # bình luận 'rule' không đếm khía cạnh


def test_rebuild_day_replaces_stale_rows(db):
    asyncio.run(cr.rebuild_day("2026-10-29"))
    db.execute("UPDATE comments SET sentiment = 'positive' WHERE id = 'c2'")
    asyncio.run(cr.rebuild_day("2026-10-29"))
    rows = db.execute(
        "SELECT stage, sentiment, SUM(n) FROM movie_comment_daily_v2 WHERE platform='tiktok' GROUP BY 1, 2 ORDER BY 1, 2"
    ).fetchall()
    assert rows == [("", "neutral", 1), ("", "positive", 1), ("da_xem", "positive", 1)]


def test_vn_days_uses_vietnam_calendar():
    late_utc = datetime(2026, 10, 29, 18, 0, tzinfo=ZoneInfo("UTC"))  # 01:00 VN ngày 30/10
    assert vn_days(2, late_utc) == ["2026-10-30", "2026-10-29"]


def test_rebuild_day_counts_comment_groups(db):
    db.executescript(
        """
        INSERT INTO comments (id, post_id, posted_at, sentiment, sentiment_source, aspects, message, parent_external_id) VALUES
          ('r1','p1','2026-10-29T05:00:00+00:00','positive','jev','["dien_vien:+"]','phản hồi','c1'),
          ('e1','p1','2026-10-29T05:00:00+00:00',NULL,NULL,NULL,'  ',NULL);
        """
    )
    assert asyncio.run(cr.rebuild_day("2026-10-29"))
    rows = db.execute(
        "SELECT platform, sentiment, after_premiere, grp, n FROM movie_comment_group_daily WHERE day='2026-10-29' ORDER BY 1, 2, 4"
    ).fetchall()
    # p1 đăng 03:00 VN 29/10 = từ ngày chiếu sớm; p2 đăng trước. Phản hồi (r1) và bình luận rỗng (e1) không đếm.
    assert rows == [
        ("facebook", "", 0, "none", 1),
        ("facebook", "", 0, "total", 1),
        ("tiktok", "negative", 1, "dien_xuat:+", 1),
        ("tiktok", "negative", 1, "kich_ban:-", 1),
        ("tiktok", "negative", 1, "total", 1),
        ("tiktok", "neutral", 1, "icon", 1),
        ("tiktok", "positive", 1, "dien_xuat:+", 1),
        ("tiktok", "positive", 1, "total", 1),
    ]


def _v2(db, where="1=1"):
    return db.execute(
        f"SELECT platform, stage, staged, sentiment, meaningful, seen_lag, n FROM movie_comment_daily_v2 WHERE {where} ORDER BY 1,2,3,4,5,6"
    ).fetchall()


def test_v2_seen_lag_buckets(db):
    # Ngày đăng 29/10 (VN). first_seen_at (UTC) -> ngày VN: cùng ngày=0, +3 ngày=3, +8 ngày=10, NULL=0, +400 ngày=365.
    db.executescript(
        """
        UPDATE comments SET first_seen_at = '2026-10-29T10:00:00+00:00' WHERE id = 'c1';
        UPDATE comments SET first_seen_at = '2026-11-01T01:00:00+00:00' WHERE id = 'c2';
        UPDATE comments SET first_seen_at = '2026-11-06T20:00:00+00:00' WHERE id = 'c3';
        UPDATE comments SET first_seen_at = '2027-12-05T01:00:00+00:00' WHERE id = 'c4';
        """
    )
    assert asyncio.run(cr.rebuild_day("2026-10-29"))
    lags = {(r[1], r[3], r[4]): r[5] for r in _v2(db, "day='2026-10-29'")}
    assert lags[("da_xem", "positive", 1)] == 0  # c1: cùng ngày
    assert lags[("", "negative", 1)] == 3  # c2: 01:00 UTC 01/11 = 08:00 VN 01/11 -> 3 ngày
    assert lags[("dang_hong", "", 1)] == 10  # c3: 03:00 VN 07/11 -> 9 ngày -> làm tròn lên 10
    assert lags[("", "neutral", 0)] == 365  # c4: > 365 ngày kẹp 365
    # c6 (ngày 30/10) không có first_seen_at -> 0.
    assert asyncio.run(cr.rebuild_day("2026-10-30"))
    assert _v2(db, "day='2026-10-30'") == [("tiktok", "", 0, "positive", 1, 0, 1)]


def test_v2_staged_ignores_placeholders(db):
    db.executescript(
        """
        INSERT INTO comments (id, post_id, posted_at, audience_stage, sentiment, sentiment_source, stage_source) VALUES
          ('s1','p1','2026-10-29T05:00:00+00:00','khac','positive','visobert',NULL),
          ('s2','p1','2026-10-29T05:00:00+00:00','khac','positive','visobert','model'),
          ('s3','p1','2026-10-29T05:00:00+00:00','hong','neutral','rule',NULL),
          ('s4','p1','2026-10-29T05:00:00+00:00','dang_hong','negative',NULL,NULL),
          ('s5','p1','2026-10-29T05:00:00+00:00',NULL,'negative','visobert',NULL),
          ('s6','p1','2026-10-29T05:00:00+00:00','khac','positive','cinesense',NULL),
          ('s7','p1','2026-10-29T05:00:00+00:00','khac','positive','cinesense','model');
        """
    )
    assert asyncio.run(cr.rebuild_day("2026-10-29"))
    # s1 (placeholder ViSoBERT) staged 0, s2 (đã qua stage_label) staged 1: hai dòng riêng cùng stage 'khac'.
    # s6/s7 (CineSense) giống s1/s2: chỉ dòng đã có stage_source mới tính là giai đoạn thật -> gộp: staged 0 x2, staged 1 x2.
    assert sorted((r[2], r[6]) for r in _v2(db, "platform='tiktok' AND stage='khac'")) == [(0, 2), (1, 2)]
    assert _v2(db, "stage='hong'") == [("tiktok", "hong", 0, "neutral", 0, 0, 1)]  # nhãn luật chưa qua stage_label
    assert [(r[2], r[6]) for r in _v2(db, "stage='dang_hong' AND platform='tiktok'")] == [(1, 1)]  # LLM (source NULL)
    assert all(r[2] == 0 for r in _v2(db, "stage=''"))  # chưa có giai đoạn


def test_v2_and_total_exclude_trend_posts(db):
    db.executescript(
        """
        INSERT INTO posts (id, movie_id, platform, relevance_label, keyword_match, trend_post, posted_at)
            VALUES ('p9','m1','tiktok','related',1,1,'2026-10-28T20:00:00+00:00');
        INSERT INTO comments (id, post_id, posted_at, sentiment, sentiment_source, message)
            VALUES ('t1','p9','2026-10-29T05:00:00+00:00','positive','jev','hưởng ứng trend');
        """
    )
    assert asyncio.run(cr.rebuild_day("2026-10-29"))
    assert sum(r[6] for r in _v2(db)) == 4  # c1-c4; t1 của bài trend bị loại
    totals = dict(
        db.execute(
            "SELECT platform || sentiment, SUM(n) FROM movie_comment_group_daily WHERE grp='total' GROUP BY 1"
        ).fetchall()
    )
    assert totals.get("tiktokpositive") == 1  # chỉ c1; t1 của bài trend không vào 'total'
    assert db.execute("SELECT grp FROM movie_comment_group_daily WHERE grp='trend'").fetchall() == [("trend",)]
    # Bảng v1 đã ngừng ghi (23/12/2026): rebuild_day không còn đụng tới nó.
    assert db.execute("SELECT COUNT(*) FROM movie_comment_daily").fetchone()[0] == 0
    assert sum(r[6] for r in _v2(db, "platform='tiktok'")) == 3


def test_rollup_clamps_da_xem_before_watched_threshold(db):
    # m1: chiếu sớm 29/10 -> mốc 2026-10-28T17:00 UTC. m3: không có premiere, khởi chiếu 01/11 -> mốc 29/10 (released - 3 ngày).
    # m4: không có ngày nào -> không cho da_xem. posted_at đúng mốc không bị kẹp.
    db.executescript(
        """
        INSERT INTO movies VALUES ('m3', '2026-11-01'), ('m4', NULL);
        INSERT INTO posts (id, movie_id, platform, relevance_label, keyword_match, trend_post) VALUES
          ('p4','m3','tiktok','related',1,0), ('p5','m4','tiktok','related',1,0);
        INSERT INTO comments (id, post_id, posted_at, audience_stage, sentiment, sentiment_source) VALUES
          ('x1','p1','2026-10-28T10:00:00+00:00','da_xem','positive','jev'),
          ('x2','p4','2026-10-28T10:00:00+00:00','da_xem','positive','jev'),
          ('x3','p4','2026-10-28T17:00:00+00:00','da_xem','positive','jev'),
          ('x4','p5','2026-10-28T20:00:00+00:00','da_xem','positive','jev'),
          ('x5','p1','2026-10-28T10:00:00+00:00','hong','positive','jev');
        """
    )
    assert asyncio.run(cr.rebuild_day("2026-10-28")) and asyncio.run(cr.rebuild_day("2026-10-29"))
    # m1 trước mốc: x1 da_xem -> khac (c1 đúng mốc giữ da_xem); m3 mốc = 28/10 17:00: x2 -> khac, x3 đúng mốc giữ; m4: khac.
    v1 = db.execute(
        "SELECT movie_id, stage, SUM(n) FROM movie_comment_daily_v2 WHERE movie_id IN ('m1','m3','m4') AND stage IN ('da_xem','khac','hong') "
        "GROUP BY 1, 2 ORDER BY 1, 2"
    ).fetchall()
    assert v1 == [
        ("m1", "da_xem", 1),
        ("m1", "hong", 1),
        ("m1", "khac", 1),
        ("m3", "da_xem", 1),
        ("m3", "khac", 1),
        ("m4", "khac", 1),
    ]
    v2 = db.execute(
        "SELECT movie_id, stage, staged, SUM(n) FROM movie_comment_daily_v2 WHERE stage IN ('da_xem','khac') GROUP BY 1, 2, 3 ORDER BY 1, 2"
    ).fetchall()
    assert ("m1", "khac", 1, 1) in v2 and ("m3", "da_xem", 1, 1) in v2 and ("m4", "khac", 1, 1) in v2

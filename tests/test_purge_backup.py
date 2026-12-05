import asyncio

from app.services.relevance import cleanup


def test_purge_backs_up_before_delete_and_keeps_posts_naming_cast(monkeypatch):
    calls: list[str] = []
    uploads: list[str] = []

    async def fake_run(sql, params):
        calls.append(sql)
        if "FROM posts AS p" in sql:  # câu lấy nội dung của lô
            return [
                {
                    "id": "a",
                    "content": "bảng cửu chương cộng trừ nhân chia",
                    "title": "Cộng Trừ Nhân Chia",
                    "director": "",
                    "cast": "",
                },
                {
                    "id": "b",
                    "content": "Anh Thư đóng vai này hay quá",
                    "title": "Cộng Trừ Nhân Chia",
                    "director": "",
                    "cast": '["Anh Thư"]',
                },
            ]
        if sql.startswith("SELECT posts.id, posts.platform") and "'not_related'" in sql:  # chọn id nhóm not_related
            return [{"id": "a", "platform": "tiktok"}, {"id": "b", "platform": "tiktok"}]
        if sql.startswith("SELECT posts.id, posts.platform"):  # chọn id nhóm uncertain
            return []
        if sql.startswith(("SELECT * FROM posts", "SELECT * \nFROM posts")):
            return [{"id": "a", "platform": "tiktok", "first_seen_at": "2026-10-20T01:00:00", "keyword_id": "k1"}]
        if sql.startswith(("SELECT * FROM comments", "SELECT * \nFROM comments")):
            return [{"id": "c1", "post_id": "a", "platform": "tiktok", "scraped_at": "2026-10-21T01:00:00"}]
        if sql.startswith("SELECT"):
            return [{"n": 0}] if "count" in sql else []
        if sql.startswith("DELETE"):
            return [{"x": 1}]
        return []

    async def fake_put(key, body):
        uploads.append(key)

    subtracted = []

    async def fake_subtract(posts, comments):
        subtracted.append((len(posts), len(comments)))

    monkeypatch.setattr(cleanup, "_run", fake_run)
    monkeypatch.setattr(cleanup, "put_object", fake_put)
    monkeypatch.setattr(cleanup, "lake_configured", lambda: True)
    monkeypatch.setattr(cleanup, "subtract_deleted", fake_subtract)
    monkeypatch.setattr(cleanup, "BATCH_PAUSE_SECONDS", 0)

    totals = asyncio.run(cleanup.purge_irrelevant_posts(grace_hours=168))

    assert totals["kept_named"] == 1  # bài nhắc Anh Thư được giữ (chuyển về uncertain)
    assert any(c.startswith("UPDATE") for c in calls)
    assert totals["by_group"] == {"not_related": 1, "uncertain": {}}
    assert len(uploads) == len(cleanup._BACKUP_TABLES)  # một file mỗi bảng cho lô duy nhất
    first_delete = next(i for i, c in enumerate(calls) if c.startswith("DELETE"))
    # Sao lưu: một câu SELECT * cho mỗi bảng trong _BACKUP_TABLES, đều trước câu DELETE đầu tiên.
    backups = [i for i, c in enumerate(calls) if c.startswith(("SELECT * FROM", "SELECT * \nFROM"))]
    assert len(backups) == len(cleanup._BACKUP_TABLES)
    assert max(backups) < first_delete  # sao lưu xong mọi bảng của lô rồi mới xoá
    assert subtracted == [(1, 1)]
    assert totals["backup"].startswith("backups/purge/")
    # Danh sách id dài đi qua json_each (một tham số) chứ không nhúng literal vào SQL.
    deletes = [c for c in calls if c.startswith("DELETE")]
    assert all("json_each" in c for c in deletes)
    assert "'" not in "".join(deletes)
    # post_transcripts xoá (qua EXISTS trên posts) TRƯỚC khi xoá posts, vì nối bằng (platform, external_id).
    transcript_delete = next(i for i, c in enumerate(calls) if c.startswith("DELETE FROM post_transcripts"))
    posts_delete = next(i for i, c in enumerate(calls) if c.startswith("DELETE FROM posts"))
    assert transcript_delete < posts_delete
    assert "EXISTS" in calls[transcript_delete]
    # movie_scenes / movie_scene_labels không bao giờ bị xoá.
    assert not any("movie_scene" in c for c in deletes)


def test_purge_refuses_without_backup_storage(monkeypatch):
    async def fake_run(sql, params):
        if sql.startswith("SELECT posts.id, posts.platform") and "'not_related'" in sql:
            return [{"id": "a", "platform": "tiktok"}]
        if "FROM posts AS p" in sql:
            return [{"id": "a", "content": "rác", "title": "X", "director": "", "cast": ""}]
        return []

    monkeypatch.setattr(cleanup, "_run", fake_run)
    monkeypatch.setattr(cleanup, "lake_configured", lambda: False)
    try:
        asyncio.run(cleanup.purge_irrelevant_posts(grace_hours=168))
    except RuntimeError as exc:
        assert "backup" in str(exc)
    else:
        raise AssertionError("purge must refuse to delete without R2 backups")


def test_dry_run_counts_run_on_sqlite(monkeypatch):
    """Xem trước tách theo nhóm. select(count).where(text(...)) không tự có FROM ("no such column" trên D1); alias +
    bảng gốc thì nhân chéo. Nhóm uncertain chỉ gồm YouTube/TikTok + keyword_match=0 + đủ ân hạn; Threads/Facebook giữ."""
    import sqlite3

    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.executescript(
        "CREATE TABLE posts (id TEXT, platform TEXT, external_id TEXT, keyword_match INTEGER, relevance_label TEXT,"
        " relevance_labeled_at TEXT, scraped_at TEXT);"
        "CREATE TABLE comments (id TEXT, post_id TEXT);"
        "CREATE TABLE post_engagement_snapshots (id TEXT, post_id TEXT);"
        "CREATE TABLE post_comment_value (post_id TEXT);"
        "CREATE TABLE post_visuals (post_id TEXT);"
        "CREATE TABLE movie_scenes (movie_id TEXT, rep_post_id TEXT);"
        "CREATE TABLE movie_scene_labels (movie_id TEXT, rep_post_id TEXT);"
        "CREATE TABLE post_transcripts (platform TEXT, external_id TEXT);"
        "INSERT INTO posts VALUES"
        " ('p1','tiktok','e1',0,'not_related','2020-01-01','2020-01-01'),"
        " ('p2','tiktok','e2',1,'related',NULL,'2020-01-01'),"
        " ('p3','youtube','e3',0,'uncertain',NULL,'2020-01-01'),"
        " ('p4','tiktok','e4',0,'uncertain','2020-01-01','2020-01-01'),"
        " ('p5','threads','e5',0,'uncertain',NULL,'2020-01-01'),"
        " ('p6','youtube','e6',0,'uncertain',NULL,'2999-01-01'),"
        " ('p7','youtube','e7',1,'uncertain',NULL,'2020-01-01');"
        "INSERT INTO comments VALUES ('c1','p1'),('c2','p1'),('c3','p2'),('c4','p3'),('c5','p5');"
        "INSERT INTO post_transcripts VALUES ('youtube','e3'),('youtube','e7'),('tiktok','e1');"
        "INSERT INTO movie_scenes VALUES ('m','p3');"
    )

    async def run(sql, params):
        return [dict(row) for row in db.execute(sql, params).fetchall()]

    monkeypatch.setattr(cleanup, "_run", run)
    result = asyncio.run(cleanup.purge_irrelevant_posts(dry_run=True, grace_hours=1))
    assert result["posts_not_related"] == 1
    assert result["posts_uncertain"] == {"youtube": 1, "tiktok": 1}
    assert result["posts"] == 3
    assert result["comments"] == 3  # c1, c2 (p1) + c4 (p3); c5 thuộc threads nên giữ
    assert result["children"]["transcripts"] == 2  # tiktok e1 + youtube e3
    assert result["children"]["movie_scenes_pointing"] == 1

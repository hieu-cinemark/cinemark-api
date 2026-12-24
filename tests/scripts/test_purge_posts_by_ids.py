"""scripts/tools/purge_posts_by_ids.py: đọc id, chia lô co giãn theo số bình luận, từ chối xoá khi không có chỗ sao lưu."""

import json

import pytest

from scripts.tools import purge_posts_by_ids as mod


def test_load_ids_dedupes_and_keeps_order(tmp_path):
    path = tmp_path / "ids.json"
    path.write_text(json.dumps(["b", "a", "b", "c"]))

    assert mod.load_ids(path) == ["b", "a", "c"]


def test_load_ids_rejects_non_list(tmp_path):
    path = tmp_path / "ids.json"
    path.write_text(json.dumps({"a": 1}))

    with pytest.raises(SystemExit):
        mod.load_ids(path)


def test_safe_reason_cleans_key():
    assert mod.safe_reason("foreign language/x") == "foreign_language_x"

    with pytest.raises(SystemExit):
        mod.safe_reason("///")


def test_summarize_counts_by_movie_and_platform():
    rows = [
        {"movie_id": "m1", "platform": "facebook"},
        {"movie_id": "m1", "platform": "threads"},
        {"movie_id": "m2", "platform": "facebook"},
    ]

    assert mod.summarize(rows) == {
        "by_movie": {"m1": 2, "m2": 1},
        "by_platform": {"facebook": 2, "threads": 1},
    }
    assert mod.by_movie_platform(rows)["m1 / facebook"] == 1


async def test_plan_batches_splits_batches_with_too_many_comments(monkeypatch):
    # Mỗi bài có 100 bình luận: lô 150 bài = 15.000 > 5.000 nên phải chia đến khi mỗi lô <= 50 bài.
    async def fake_count(table, column, batch):
        return len(batch) * 100 if table == "comments" else 0

    monkeypatch.setattr(mod, "count_table", fake_count)
    ids = [f"p{i}" for i in range(150)]

    batches, totals = await mod.plan_batches(ids)

    assert sum(len(b) for b in batches) == 150
    assert all(len(b) * 100 <= mod.MAX_COMMENTS_PER_BATCH for b in batches)
    assert [i for b in batches for i in b] == ids
    assert totals["comments"] == 15000
    assert totals["posts"] == 150


async def test_plan_batches_keeps_single_heavy_post(monkeypatch):
    async def fake_count(table, column, batch):
        return 9000 if table == "comments" else 0

    monkeypatch.setattr(mod, "count_table", fake_count)

    batches, _ = await mod.plan_batches(["only"])

    assert batches == [["only"]]


async def test_apply_without_any_backup_location_refuses(monkeypatch, tmp_path):
    path = tmp_path / "ids.json"
    path.write_text(json.dumps(["a"]))
    monkeypatch.setattr(mod, "lake_configured", lambda: False)

    with pytest.raises(SystemExit):
        await mod.run(path, "foreign_language", None, apply=True)


async def test_delete_all_backs_up_then_deletes_each_batch(monkeypatch):
    calls: list[str] = []

    async def fake_backup(batch, run_key, number, local_dir, deleted_ids):
        calls.append(f"backup{number}")

        return {"posts": [{"id": i} for i in batch], "comments": []}

    async def fake_delete(batch, totals):
        calls.append(f"delete{totals['batches']}")
        totals["posts"] += len(batch)
        totals["batches"] += 1

    async def fake_subtract(posts, comments):
        return None

    async def fake_sleep(seconds):
        return None

    monkeypatch.setattr(mod, "_back_up_batch", fake_backup)
    monkeypatch.setattr(mod, "_delete_batch", fake_delete)
    monkeypatch.setattr(mod, "subtract_deleted", fake_subtract)
    monkeypatch.setattr(mod.asyncio, "sleep", fake_sleep)

    totals = await mod.delete_all([["a", "b"], ["c"]], "backups/x", None)

    assert calls == ["backup0", "delete0", "backup1", "delete1"]
    assert totals["posts"] == 3

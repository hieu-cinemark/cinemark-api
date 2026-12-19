"""SQL của job gợi ý phim: upsert không đè trạng thái người dùng chọn, fill_movie không đè giá trị có sẵn."""

import json

from app.repositories.d1.movies import suggestions as repo
from app.repositories.d1.sql import compile_sql


def _row(**extra):
    row = {column: None for column in repo.UPSERT_COLUMNS}
    row.update({"id": "tmdb:1", "title": "A", "status": "pending", "first_seen_at": "t0", "updated_at": "t1"})
    row.update(extra)

    return row


def test_upsert_is_one_insert_select_with_protected_status_and_no_first_seen_at_update():
    sql, params = compile_sql(repo.build_upsert([_row(), _row(id="tmdb:2")]))
    on_conflict = sql[sql.index("ON CONFLICT") :]
    assert sql.startswith("INSERT INTO movie_suggestions")
    assert "json_each" in sql
    payloads = [json.loads(p) for p in params if isinstance(p, str) and p.startswith("[{")]
    assert len(payloads) == 1
    assert len(payloads[0]) == 2
    assert "ON CONFLICT (id) DO UPDATE" in on_conflict
    assert (
        "status = CASE WHEN (movie_suggestions.status IN (?, ?)) THEN movie_suggestions.status ELSE excluded.status END"
        in (on_conflict)
    )
    assert "movie_id = coalesce(excluded.movie_id, movie_suggestions.movie_id)" in on_conflict
    assert "first_seen_at" not in on_conflict
    assert "id = excluded.id" not in on_conflict
    assert params[-2:] == ["dismissed", "followed"]


def test_upsert_batches_by_json_size():
    big = "x" * 25_000
    batches = repo._json_batches(
        [_row(description=big), _row(id="tmdb:2", description=big), _row(id="tmdb:3", description=big)]
    )
    assert [len(batch) for batch in batches] == [2, 1]
    assert repo._json_batches([]) == []


def test_fill_movie_sql_sets_each_column_with_case_when_empty():
    sql, params = compile_sql(repo.build_fill("m1", {"director": "A", "cast": '["X"]'}, "now"))
    assert sql.startswith("UPDATE movies SET")
    assert (
        "director=CASE WHEN (movies.director IS NULL OR trim(movies.director) = ?) THEN ? ELSE movies.director END"
        in sql
    )
    assert 'trim(movies."cast") = ?' in sql
    assert 'ELSE movies."cast" END' in sql
    assert "updated_at=?" in sql
    assert sql.rstrip().endswith("WHERE movies.id = ?")
    assert "enabled" not in sql
    assert "[]" in params
    assert params.count("") == 2
    assert "m1" == params[-1]

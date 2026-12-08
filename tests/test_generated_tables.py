"""Kiểm tra generated_tables.py (bảng D1 sinh tự động) và tables.py trỏ vào nó.

Test offline chỉ đọc code; test online (đọc D1 thật, chỉ SELECT/PRAGMA) bỏ qua mặc định - bật bằng D1_ONLINE_TESTS=1.
"""

from __future__ import annotations

import os

import pytest
from sqlalchemy import Table

from app.repositories.d1 import generated_tables, tables
from app.repositories.d1.sql import compile_sql
from scripts.tools import gen_d1_tables


def table_names_in_tables_module() -> list[str]:
    """Tên biến Table mà tables.py xuất ra."""
    names = []
    for name, value in vars(tables).items():
        if isinstance(value, Table):
            names.append(name)
    return names


def test_generated_tables_import_and_database_map() -> None:
    assert generated_tables.TABLE_DATABASE["posts"] == "scraper"
    assert generated_tables.TABLE_DATABASE["users"] == "app"
    assert generated_tables.TABLE_DATABASE["platform_accounts"] == "config"
    assert generated_tables.database_of(generated_tables.posts) == "scraper"
    assert generated_tables.database_of(generated_tables.media_faces) == "app"
    assert generated_tables.database_of(generated_tables.config_settings) == "config"


def test_settings_collision_is_prefixed_by_database() -> None:
    assert generated_tables.scraper_settings.name == "settings"
    assert generated_tables.config_settings.name == "settings"
    assert generated_tables.scraper_settings is not generated_tables.config_settings
    assert not hasattr(generated_tables, "settings")


def test_all_tables_py_names_point_to_generated_tables() -> None:
    names = table_names_in_tables_module()
    assert len(names) >= 20
    for name in names:
        table = getattr(tables, name)
        assert table in vars(generated_tables).values(), name


def test_posts_columns() -> None:
    columns = set(tables.posts.columns.keys())
    for name in ("id", "movie_id", "platform", "external_id", "content", "posted_at", "sentiment", "relevance_label"):
        assert name in columns, name
    for name in tables.ENGAGEMENT_COLUMNS:
        assert name in columns, name
    assert tables.posts.c.id.primary_key


def test_comments_columns() -> None:
    columns = set(tables.comments.columns.keys())
    for name in ("id", "post_id", "platform", "message", "posted_at", "sentiment", "parent_external_id", "aspects"):
        assert name in columns, name


def test_media_faces_columns() -> None:
    columns = set(tables.media_faces.columns.keys())
    for name in ("id", "file_id", "project_id", "bbox", "embedding", "person_id", "assign_source", "quality"):
        assert name in columns, name


def test_composite_primary_key() -> None:
    pk = {column.name for column in tables.movie_scenes.primary_key.columns}
    assert pk == {"movie_id", "rank"}


def test_generated_table_compiles_to_sql() -> None:
    sql, params = compile_sql(tables.posts.select().where(tables.posts.c.id == "p1"))
    assert "FROM posts" in sql
    assert params == ["p1"]


def test_render_is_deterministic_and_has_header() -> None:
    schema = {
        "scraper": {
            "settings": [
                {"tbl": "settings", "cid": 0, "col": "key", "col_type": "TEXT", "not_null": 1, "pk": 1},
            ],
        },
        "app": {},
        "config": {
            "settings": [
                {"tbl": "settings", "cid": 0, "col": "id", "col_type": "TEXT", "not_null": 1, "pk": 1},
                {"tbl": "settings", "cid": 1, "col": "n", "col_type": "INTEGER", "not_null": 1, "pk": 0},
                {"tbl": "settings", "cid": 2, "col": "x", "col_type": "REAL", "not_null": 0, "pk": 0},
            ],
        },
    }
    text = gen_d1_tables.render(schema)
    assert text == gen_d1_tables.render(schema)
    assert "FILE SINH TỰ ĐỘNG - đừng sửa tay" in text
    assert "scraper_settings = Table(" in text
    assert "config_settings = Table(" in text
    assert 'Column("n", Integer, nullable=False),' in text
    assert 'Column("x", Float),' in text


@pytest.mark.skipif(not os.getenv("D1_ONLINE_TESTS"), reason="Cần mạng + khoá D1 thật; bật bằng D1_ONLINE_TESTS=1")
async def test_generated_file_matches_live_d1() -> None:
    schema = await gen_d1_tables.fetch_schema()
    expected = gen_d1_tables.render(schema)
    current = gen_d1_tables.OUTPUT_PATH.read_text(encoding="utf-8")
    assert current == expected, "generated_tables.py lệch D1 thật - chạy python -m scripts.tools.gen_d1_tables"

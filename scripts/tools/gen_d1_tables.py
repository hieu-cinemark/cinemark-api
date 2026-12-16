"""Sinh app/repositories/d1/generated_tables.py từ schema D1 thật (chỉ đọc, không ghi gì lên D1).

Nguồn khai báo bảng duy nhất là Drizzle ở cinemark/apps/api/src/schema; phía Python không tự gõ danh sách cột nữa mà sinh
file từ chính D1 (đã khớp Drizzle qua `pnpm db:drift`). Chạy từ thư mục gốc cinemark-api:

    .venv/bin/python -m scripts.tools.gen_d1_tables           # ghi lại generated_tables.py
    .venv/bin/python -m scripts.tools.gen_d1_tables --check   # chỉ so sánh với file hiện có, lệch thì thoát mã 1

Quy tắc đặt tên biến Python: giữ nguyên tên bảng; nếu cùng tên xuất hiện ở nhiều database thì thêm tiền tố database
(vd. scraper_settings, config_settings). Mỗi database có một MetaData riêng (tránh đụng tên giữa các database).
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

from app.core.config import settings
from app.core.logging import get_logger

logger = get_logger(__name__)

OUTPUT_PATH = Path(__file__).resolve().parents[2] / "app" / "repositories" / "d1" / "generated_tables.py"

# Thứ tự database trong file sinh ra (alias của app/clients/databases/d1.py).
DATABASES = ("scraper", "app", "config")

HEADER = '''"""FILE SINH TỰ ĐỘNG - đừng sửa tay; chạy python -m scripts.tools.gen_d1_tables

Mọi bảng của 3 database D1 (scraper, app, config) với ĐẦY ĐỦ cột, đọc từ schema thật. Nguồn khai báo bảng là Drizzle ở
cinemark/apps/api/src/schema; Python không CREATE/ALTER bảng. Bảng chỉ dùng để dựng query SQLAlchemy Core (compile_sql).
"""

from sqlalchemy import Column, Float, Integer, LargeBinary, MetaData, Table, Text  # noqa: F401
'''

# Một câu lấy tất cả cột của mọi bảng thường trong một database.
SCHEMA_SQL = """
SELECT m.name AS tbl, p.cid AS cid, p.name AS col, p.type AS col_type, p."notnull" AS not_null, p.pk AS pk
FROM sqlite_master AS m
JOIN pragma_table_info(m.name) AS p
WHERE m.type = 'table'
  AND m.name NOT LIKE 'sqlite\\_%' ESCAPE '\\'
  AND m.name NOT LIKE '\\_cf\\_%' ESCAPE '\\'
  AND m.name != 'd1_migrations'
ORDER BY m.name, p.cid
"""


def quote(text: str) -> str:
    """Chuỗi Python nháy kép (cùng kiểu ruff format nên file sinh ra không bị format lại).

    Args:
        text: Văn bản đầu vào.
    """
    return '"' + text + '"'


def column_type(declared: str) -> str:
    """Tên kiểu SQLAlchemy theo type affinity của SQLite (rule 3.1 của tài liệu SQLite)."""
    upper = (declared or "").upper()
    if "INT" in upper:
        return "Integer"
    if "CHAR" in upper or "CLOB" in upper or "TEXT" in upper:
        return "Text"
    if "BLOB" in upper or upper == "":
        return "LargeBinary"
    # REAL / FLOA / DOUB và NUMERIC đều xử lý như số thực.
    return "Float"


def group_tables(rows: list[dict]) -> dict[str, list[dict]]:
    """Gom các dòng PRAGMA thành {tên bảng: [cột theo thứ tự cid]}, bảng sắp theo tên.

    Args:
        rows: Danh sách bản ghi nguồn.
    """
    tables: dict[str, list[dict]] = {}
    for row in rows:
        tables.setdefault(row["tbl"], []).append(row)
    ordered: dict[str, list[dict]] = {}
    for name in sorted(tables):
        ordered[name] = sorted(tables[name], key=lambda r: r["cid"])
    return ordered


def python_names(schema: dict[str, dict[str, list[dict]]]) -> dict[tuple[str, str], str]:
    """Đặt tên biến Python cho từng (database, bảng); chỉ thêm tiền tố database khi tên trùng giữa các database."""
    count: dict[str, int] = {}
    for tables in schema.values():
        for name in tables:
            count[name] = count.get(name, 0) + 1
    names: dict[tuple[str, str], str] = {}
    for database, tables in schema.items():
        for name in tables:
            if count[name] > 1:
                names[(database, name)] = f"{database}_{name}"
            else:
                names[(database, name)] = name
    return names


def render_column(col: dict) -> str:
    """Một dòng Column(...) cho cột PRAGMA."""
    parts = [quote(col["col"]), column_type(col["col_type"])]
    if col["pk"]:
        parts.append("primary_key=True")
    elif col["not_null"]:
        parts.append("nullable=False")
    return "    Column(" + ", ".join(parts) + "),"


def render(schema: dict[str, dict[str, list[dict]]]) -> str:
    """Dựng toàn bộ nội dung generated_tables.py từ schema {database: {bảng: [cột]}} (hàm thuần, dùng chung với test)."""
    names = python_names(schema)
    lines: list[str] = [HEADER]
    for database in schema:
        lines.append(f"{database}_metadata = MetaData()")
    lines.append("")
    for database, tables in schema.items():
        lines.append("")
        lines.append(f"# Database {database}")
        lines.append("")
        for name, columns in tables.items():
            lines.append(f"{names[(database, name)]} = Table(")
            lines.append(f"    {quote(name)},")
            lines.append(f"    {database}_metadata,")
            for col in columns:
                lines.append(render_column(col))
            lines.append(")")
            lines.append("")
    lines.append("")
    lines.append("# Bảng -> alias database (đối số `database=` của d1_query/d1_exec), khoá là tên biến Python.")
    lines.append("TABLE_DATABASE = {")
    for database, tables in schema.items():
        for name in tables:
            lines.append(f"    {quote(names[(database, name)])}: {quote(database)},")
    lines.append("}")
    lines.append("")
    lines.append("")
    lines.append("def database_of(table: Table) -> str:")
    lines.append('    """Alias database của một Table sinh ra (scraper / app / config)."""')
    lines.append("    for database, metadata in (")
    for database in schema:
        lines.append(f"        ({quote(database)}, {database}_metadata),")
    lines.append("    ):")
    lines.append("        if table.metadata is metadata:")
    lines.append("            return database")
    lines.append('    raise KeyError(f"Table is not in generated_tables: {table.name}")')
    lines.append("")
    return "\n".join(lines)


async def fetch_schema() -> dict[str, dict[str, list[dict]]]:
    """Đọc schema của 3 database D1 thật (chỉ SELECT/PRAGMA)."""
    # Luôn đọc D1 thật, không đọc file SQLite local.
    settings.db_mode = "remote"
    from app.clients.databases.d1 import d1_query

    schema: dict[str, dict[str, list[dict]]] = {}
    for database in DATABASES:
        rows = await d1_query(SCHEMA_SQL, database=database, timeout=60.0)
        if rows is None:
            raise RuntimeError(f"Không đọc được schema database D1 '{database}' (thiếu cấu hình hoặc lỗi mạng)")
        schema[database] = group_tables(rows)
    return schema


async def main() -> int:
    """Chạy điểm vào của công cụ dòng lệnh."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true", help="chỉ so sánh với file hiện có, không ghi")
    args = parser.parse_args()

    content = render(await fetch_schema())
    if args.check:
        current = OUTPUT_PATH.read_text(encoding="utf-8") if OUTPUT_PATH.exists() else ""
        if current != content:
            logger.warning("gen_d1_tables_drift", hint="chạy lại python -m scripts.tools.gen_d1_tables")
            return 1
        logger.info("gen_d1_tables_in_sync")
        return 0

    OUTPUT_PATH.write_text(content, encoding="utf-8")
    logger.info("gen_d1_tables_written", path=str(OUTPUT_PATH))
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))

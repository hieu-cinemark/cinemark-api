"""Repository D1 theo từng bảng - xem posts.py/comments.py. Mỗi repository giữ phần SQL
thô của một bảng (schema ở cinemark-scraper/src/db/schema.ts); tầng truyền tải (d1_query qua
HTTP hoặc local) nằm ở app/clients/databases/d1.py và mọi repository gọi qua đó."""

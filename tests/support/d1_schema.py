"""Schema SQLite của database config trên D1, chép từ D1 thật (sqlite_master) cho test chạy SQL trong bộ nhớ.

Nguồn khai báo bảng là Drizzle ở cinemark/apps/api/src/schema; file này chỉ là bản sao để test có đúng DEFAULT / NOT NULL như D1.
Làm mới: SELECT type, name, sql FROM sqlite_master (database config) rồi dán lại.
"""

import sqlite3

CONFIG_SCHEMA = (
    """CREATE TABLE account_events (
    id INTEGER NOT NULL,
    at TEXT NOT NULL,
    platform TEXT NOT NULL,
    account_key TEXT NOT NULL,
    event TEXT NOT NULL,
    details TEXT DEFAULT '{}' NOT NULL,
    PRIMARY KEY (id)
)""",
    """CREATE TABLE ai_accuracy_runs (
    id INTEGER NOT NULL,
    labeled_at TEXT NOT NULL,
    sample_size INTEGER NOT NULL,
    metrics TEXT NOT NULL,
    note TEXT,
    created_at TEXT NOT NULL,
    PRIMARY KEY (id)
)""",
    """CREATE TABLE ai_providers (
    "key" TEXT NOT NULL,
    base_url TEXT DEFAULT '' NOT NULL,
    api_key TEXT DEFAULT '' NOT NULL,
    model TEXT DEFAULT '' NOT NULL,
    reasoning_effort TEXT DEFAULT '' NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY ("key")
)""",
    """CREATE TABLE ai_settings (
    id INTEGER NOT NULL,
    enabled INTEGER DEFAULT 0 NOT NULL,
    model TEXT DEFAULT '' NOT NULL,
    prompts TEXT DEFAULT '{}' NOT NULL,
    active_provider TEXT DEFAULT '' NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (id)
)""",
    """CREATE TABLE cleanup_run_history (
    id INTEGER NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    dry_run INTEGER DEFAULT 0 NOT NULL,
    triggered_by TEXT DEFAULT 'schedule' NOT NULL,
    posts_deleted INTEGER DEFAULT 0 NOT NULL,
    comments_deleted INTEGER DEFAULT 0 NOT NULL,
    snapshots_deleted INTEGER DEFAULT 0 NOT NULL,
    batches INTEGER DEFAULT 0 NOT NULL,
    remaining_posts INTEGER,
    error TEXT,
    PRIMARY KEY (id)
)""",
    """CREATE TABLE cleanup_settings (
    id INTEGER NOT NULL,
    settings TEXT DEFAULT '{}' NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (id)
)""",
    """CREATE TABLE comment_crawl_schedules (
    platform TEXT NOT NULL,
    run_time TEXT DEFAULT '08:00' NOT NULL,
    enabled INTEGER DEFAULT 0 NOT NULL,
    top_n INTEGER DEFAULT 15 NOT NULL,
    last_triggered_date TEXT,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (platform)
)""",
    """CREATE TABLE crawl_schedules (
    platform TEXT NOT NULL,
    run_time TEXT DEFAULT '07:00' NOT NULL,
    enabled INTEGER DEFAULT 1 NOT NULL,
    last_triggered_date TEXT,
    nurture_before INTEGER DEFAULT 0 NOT NULL,
    nurture_after INTEGER DEFAULT 0 NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (platform)
)""",
    """CREATE TABLE discovery_settings (
    id INTEGER NOT NULL,
    enabled INTEGER DEFAULT 1 NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (id)
)""",
    """CREATE TABLE external_api_keys (
    name TEXT NOT NULL,
    api_key TEXT DEFAULT '' NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (name)
)""",
    """CREATE TABLE filter_keywords (
    id INTEGER NOT NULL,
    keyword TEXT NOT NULL,
    category TEXT NOT NULL,
    enabled INTEGER DEFAULT 1 NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (id),
    UNIQUE (category, keyword)
)""",
    """CREATE TABLE omar_api_settings (
    id INTEGER NOT NULL,
    api_key TEXT DEFAULT '' NOT NULL,
    requests_per_minute INTEGER DEFAULT 0 NOT NULL,
    daily_requests INTEGER DEFAULT 0 NOT NULL,
    concurrency INTEGER DEFAULT 0 NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (id)
)""",
    """CREATE TABLE platform_accounts (
    id INTEGER NOT NULL,
    platform TEXT NOT NULL,
    account_id TEXT NOT NULL,
    password TEXT DEFAULT '' NOT NULL,
    totp_secret TEXT DEFAULT '' NOT NULL,
    cookie TEXT DEFAULT '' NOT NULL,
    token TEXT DEFAULT '' NOT NULL,
    email TEXT DEFAULT '' NOT NULL,
    email_password TEXT DEFAULT '' NOT NULL,
    enabled INTEGER DEFAULT 1 NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    last_checked_at TEXT,
    last_check_status TEXT,
    last_check_note TEXT,
    status TEXT DEFAULT 'active' NOT NULL,
    cooldown_until TEXT,
    consecutive_failures INTEGER DEFAULT 0 NOT NULL,
    last_used_at TEXT,
    nurture_only INTEGER DEFAULT 0 NOT NULL,
    pool_id TEXT,
    PRIMARY KEY (id)
)""",
    """CREATE TABLE platform_proxies (
    id INTEGER NOT NULL,
    platform TEXT DEFAULT 'all' NOT NULL,
    proxy_url TEXT NOT NULL,
    username TEXT DEFAULT '' NOT NULL,
    password TEXT DEFAULT '' NOT NULL,
    login_use_proxy INTEGER DEFAULT 0 NOT NULL,
    enabled INTEGER DEFAULT 1 NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    status TEXT DEFAULT 'active' NOT NULL,
    cooldown_until TEXT,
    consecutive_failures INTEGER DEFAULT 0 NOT NULL,
    last_used_at TEXT,
    ip_type TEXT DEFAULT 'unknown' NOT NULL,
    provider_key TEXT,
    provider_ref TEXT,
    pool_id TEXT,
    PRIMARY KEY (id)
)""",
    """CREATE TABLE proxy_pools (
    id TEXT NOT NULL,
    name TEXT NOT NULL,
    platform TEXT NOT NULL,
    note TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (id)
)""",
    """CREATE TABLE proxy_providers (
    "key" TEXT NOT NULL,
    api_url TEXT DEFAULT '' NOT NULL,
    token TEXT DEFAULT '' NOT NULL,
    updated_at TEXT NOT NULL,
    last_used_at TEXT,
    last_status TEXT,
    PRIMARY KEY ("key")
)""",
    """CREATE TABLE proxy_settings (
    id INTEGER NOT NULL,
    settings TEXT DEFAULT '{}' NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (id)
)""",
    """CREATE TABLE settings (
  id TEXT PRIMARY KEY,
  key TEXT NOT NULL,
  value TEXT NOT NULL,
  updated_by TEXT,
  created_at TEXT DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT DEFAULT CURRENT_TIMESTAMP
)""",
    """CREATE INDEX account_events_account_at ON account_events (platform, account_key, at)""",
    """CREATE INDEX cleanup_run_history_started_at_idx ON cleanup_run_history (started_at)""",
    """CREATE INDEX platform_accounts_platform_idx ON platform_accounts (platform)""",
    """CREATE INDEX platform_proxies_platform_idx ON platform_proxies (platform)""",
    """CREATE INDEX platform_accounts_pool_idx ON platform_accounts (pool_id)""",
    """CREATE INDEX platform_proxies_pool_idx ON platform_proxies (pool_id)""",
    """CREATE UNIQUE INDEX proxy_pools_platform_name_unique ON proxy_pools (platform, name)""",
)


def create_config_schema(db: sqlite3.Connection) -> None:
    """Tạo mọi bảng + index của database config trong kết nối SQLite `db`."""
    for statement in CONFIG_SCHEMA:
        db.execute(statement)
    db.commit()

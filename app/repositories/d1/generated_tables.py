"""FILE SINH TỰ ĐỘNG - đừng sửa tay; chạy python -m scripts.tools.gen_d1_tables

Mọi bảng của 3 database D1 (scraper, app, config) với ĐẦY ĐỦ cột, đọc từ schema thật. Nguồn khai báo bảng là Drizzle ở
cinemark/apps/api/src/schema; Python không CREATE/ALTER bảng. Bảng chỉ dùng để dựng query SQLAlchemy Core (compile_sql).
"""

from sqlalchemy import Column, Float, Integer, MetaData, Table, Text

scraper_metadata = MetaData()
app_metadata = MetaData()
config_metadata = MetaData()


# Database scraper

ai_runtime = Table(
    "ai_runtime",
    scraper_metadata,
    Column("key", Text, primary_key=True),
    Column("base_url", Text, nullable=False),
    Column("chat_path", Text, nullable=False),
    Column("api_key", Text, nullable=False),
    Column("model", Text, nullable=False),
    Column("image_model", Text, nullable=False),
    Column("decisions_path", Text, nullable=False),
    Column("comment_model", Text, nullable=False),
    Column("post_model", Text, nullable=False),
    Column("active", Integer, nullable=False),
    Column("updated_at", Text, nullable=False),
)

apidirect_api_keys = Table(
    "apidirect_api_keys",
    scraper_metadata,
    Column("id", Text, primary_key=True),
    Column("api_key", Text, nullable=False),
    Column("label", Text, nullable=False),
    Column("enabled", Integer, nullable=False),
    Column("monthly_quota", Integer, nullable=False),
    Column("requests_used", Integer, nullable=False),
    Column("last_reset_at", Text),
    Column("created_at", Text, nullable=False),
)

attack_history = Table(
    "attack_history",
    scraper_metadata,
    Column("id", Text, primary_key=True),
    Column("movie_id", Text, nullable=False),
    Column("computed_at", Text, nullable=False),
    Column("status", Text, nullable=False),
    Column("confidence", Text, nullable=False),
    Column("fired_json", Text, nullable=False),
    Column("negatives", Integer, nullable=False),
    Column("accounts", Integer, nullable=False),
    Column("payload_gz", Text, nullable=False),
)

attack_signals = Table(
    "attack_signals",
    scraper_metadata,
    Column("id", Text, primary_key=True),
    Column("movie_id", Text, nullable=False),
    Column("computed_at", Text, nullable=False),
    Column("window_start", Text, nullable=False),
    Column("window_end", Text, nullable=False),
    Column("status", Text, nullable=False),
    Column("confidence", Text, nullable=False),
    Column("reasons_json", Text, nullable=False),
    Column("signals_json", Text, nullable=False),
    Column("summary", Text),
)

author_reputation = Table(
    "author_reputation",
    scraper_metadata,
    Column("platform", Text, primary_key=True),
    Column("author", Text, primary_key=True),
    Column("distinct_movies", Integer, nullable=False),
    Column("confirmed_posts", Integer, nullable=False),
    Column("updated_at", Text, nullable=False),
)

channel_profiles = Table(
    "channel_profiles",
    scraper_metadata,
    Column("platform", Text, primary_key=True),
    Column("handle", Text, primary_key=True),
    Column("name", Text),
    Column("followers", Integer),
    Column("followers_at", Text),
    Column("niche", Text),
    Column("niche_confidence", Integer),
    Column("niche_reason", Text),
    Column("niche_source", Text),
    Column("niche_at", Text),
    Column("custom_name", Text),
    Column("custom_url", Text),
    Column("followers_source", Text),
)

comment_cluster_members = Table(
    "comment_cluster_members",
    scraper_metadata,
    Column("movie_id", Text, primary_key=True),
    Column("cluster", Integer, primary_key=True),
    Column("comment_id", Text, primary_key=True),
)

comment_cluster_topics = Table(
    "comment_cluster_topics",
    scraper_metadata,
    Column("movie_id", Text, primary_key=True),
    Column("cluster", Integer, primary_key=True),
    Column("name", Text, nullable=False),
    Column("description", Text),
    Column("kind", Text),
    Column("comments", Integer, nullable=False),
    Column("share_percent", Float),
    Column("merge_with", Text),
    Column("generated_at", Text, nullable=False),
    Column("positive", Integer),
    Column("negative", Integer),
    Column("neutral", Integer),
    Column("summary", Text),
    Column("posts", Integer),
)

comments = Table(
    "comments",
    scraper_metadata,
    Column("id", Text, primary_key=True),
    Column("post_id", Text, nullable=False),
    Column("platform", Text, nullable=False),
    Column("external_id", Text, nullable=False),
    Column("message", Text),
    Column("author_name", Text),
    Column("author_id", Text),
    Column("author_url", Text),
    Column("author_profile_picture", Text),
    Column("reactions_count", Integer, nullable=False),
    Column("replies_count", Integer, nullable=False),
    Column("posted_at", Text),
    Column("scraped_at", Text, nullable=False),
    Column("raw_json", Text),
    Column("sentiment", Text),
    Column("sentiment_classified_at", Text),
    Column("parent_external_id", Text),
    Column("relevance_confidence", Float),
    Column("relevance_labeled_at", Text),
    Column("relevance_label", Text),
    Column("aspects", Text),
    Column("audience_stage", Text),
    Column("insights_classified_at", Text),
    Column("sentiment_source", Text),
    Column("sentiment_confidence", Float),
    Column("aspects_source", Text),
    Column("first_seen_at", Text),
    Column("stage_source", Text),
    Column("negative_target", Text),
)

hashtag_ai_decisions = Table(
    "hashtag_ai_decisions",
    scraper_metadata,
    Column("movie_id", Text, primary_key=True),
    Column("tag", Text, primary_key=True),
    Column("display", Text, nullable=False),
    Column("source", Text, nullable=False),
    Column("seen", Integer, nullable=False),
    Column("verdict", Text),
    Column("confidence", Integer),
    Column("reason", Text),
    Column("status", Text, nullable=False),
    Column("keyword_id", Text),
    Column("decided_at", Text, nullable=False),
    Column("parent_keyword_id", Text),
    Column("depth", Integer, nullable=False),
)

keywords = Table(
    "keywords",
    scraper_metadata,
    Column("id", Text, primary_key=True),
    Column("movie_id", Text, nullable=False),
    Column("platform", Text, nullable=False),
    Column("keyword", Text, nullable=False),
    Column("enabled", Integer, nullable=False),
    Column("created_at", Text, nullable=False),
    Column("related_keywords", Text, nullable=False),
)

movie_aspect_daily = Table(
    "movie_aspect_daily",
    scraper_metadata,
    Column("movie_id", Text, primary_key=True),
    Column("day", Text, primary_key=True),
    Column("aspect", Text, primary_key=True),
    Column("n", Integer, nullable=False),
    Column("run", Text, nullable=False),
)

movie_comment_daily = Table(
    "movie_comment_daily",
    scraper_metadata,
    Column("movie_id", Text, primary_key=True),
    Column("day", Text, primary_key=True),
    Column("platform", Text, primary_key=True),
    Column("stage", Text, primary_key=True),
    Column("sentiment", Text, primary_key=True),
    Column("meaningful", Integer, primary_key=True),
    Column("n", Integer, nullable=False),
    Column("run", Text, nullable=False),
)

movie_comment_daily_v2 = Table(
    "movie_comment_daily_v2",
    scraper_metadata,
    Column("movie_id", Text, primary_key=True),
    Column("day", Text, primary_key=True),
    Column("platform", Text, primary_key=True),
    Column("stage", Text, primary_key=True),
    Column("staged", Integer, primary_key=True),
    Column("sentiment", Text, primary_key=True),
    Column("meaningful", Integer, primary_key=True),
    Column("seen_lag", Integer, primary_key=True),
    Column("n", Integer, nullable=False),
    Column("run", Text, nullable=False),
)

movie_comment_group_daily = Table(
    "movie_comment_group_daily",
    scraper_metadata,
    Column("movie_id", Text, primary_key=True),
    Column("day", Text, primary_key=True),
    Column("platform", Text, primary_key=True),
    Column("sentiment", Text, primary_key=True),
    Column("after_premiere", Integer, primary_key=True),
    Column("grp", Text, primary_key=True),
    Column("n", Integer, nullable=False),
    Column("run", Text, nullable=False),
)

movie_comment_hourly = Table(
    "movie_comment_hourly",
    scraper_metadata,
    Column("movie_id", Text, primary_key=True),
    Column("hour", Text, primary_key=True),
    Column("total", Integer, nullable=False),
    Column("negative", Integer, nullable=False),
    Column("run", Text, nullable=False),
)

movie_events = Table(
    "movie_events",
    scraper_metadata,
    Column("id", Text, primary_key=True),
    Column("movie_id", Text, nullable=False),
    Column("kind", Text, nullable=False),
    Column("name", Text, nullable=False),
    Column("at", Text, nullable=False),
    Column("created_by", Text),
    Column("updated_at", Text),
)

movie_measure_settings = Table(
    "movie_measure_settings",
    scraper_metadata,
    Column("movie_id", Text, primary_key=True),
    Column("premiere_date", Text),
    Column("extra_times", Text),
    Column("updated_by", Text),
    Column("updated_at", Text),
)

movie_measurements = Table(
    "movie_measurements",
    scraper_metadata,
    Column("movie_id", Text, primary_key=True),
    Column("measured_for", Text, primary_key=True),
    Column("status", Text, primary_key=True),
    Column("computed_at", Text, nullable=False),
    Column("reasons", Text),
    Column("metrics_json", Text, nullable=False),
)

movie_phases = Table(
    "movie_phases",
    scraper_metadata,
    Column("id", Text, primary_key=True),
    Column("movie_id", Text, nullable=False),
    Column("name", Text, nullable=False),
    Column("start_date", Text, nullable=False),
    Column("end_date", Text, nullable=False),
    Column("owner", Text),
    Column("created_by", Text),
    Column("updated_at", Text),
)

movie_post_daily = Table(
    "movie_post_daily",
    scraper_metadata,
    Column("day", Text, primary_key=True),
    Column("seen_age", Integer, primary_key=True),
    Column("movie_id", Text, primary_key=True),
    Column("platform", Text, primary_key=True),
    Column("organic", Integer, primary_key=True),
    Column("posts", Integer, nullable=False),
    Column("discussions", Integer, nullable=False),
    Column("shares", Integer, nullable=False),
    Column("views", Integer, nullable=False),
    Column("run", Text),
)

movie_post_daily_shadow = Table(
    "movie_post_daily_shadow",
    scraper_metadata,
    Column("day", Text, primary_key=True),
    Column("seen_age", Integer, primary_key=True),
    Column("movie_id", Text, primary_key=True),
    Column("platform", Text, primary_key=True),
    Column("organic", Integer, primary_key=True),
    Column("posts", Integer, nullable=False),
    Column("discussions", Integer, nullable=False),
    Column("shares", Integer, nullable=False),
    Column("views", Integer, nullable=False),
    Column("run", Text),
)

movie_post_rollup_days = Table(
    "movie_post_rollup_days",
    scraper_metadata,
    Column("day", Text, primary_key=True),
    Column("computed_at", Integer, nullable=False),
    Column("version", Integer, nullable=False),
)

movie_post_rollup_days_shadow = Table(
    "movie_post_rollup_days_shadow",
    scraper_metadata,
    Column("day", Text, primary_key=True),
    Column("computed_at", Integer, nullable=False),
)

movie_press_reviews = Table(
    "movie_press_reviews",
    scraper_metadata,
    Column("movie_id", Text, primary_key=True),
    Column("snapshot_id", Text, nullable=False),
    Column("fetched_at", Text, nullable=False),
    Column("next_refresh_at", Text, nullable=False),
    Column("response_json", Text, nullable=False),
    Column("analysis_text", Text),
    Column("analysis_at", Text),
    Column("analysis_model", Text),
    Column("analysis_lock_owner", Text),
    Column("analysis_lock_until", Integer),
)

movie_scene_labels = Table(
    "movie_scene_labels",
    scraper_metadata,
    Column("movie_id", Text, primary_key=True),
    Column("rep_post_id", Text, primary_key=True),
    Column("label", Text, nullable=False),
    Column("description", Text),
    Column("confident", Integer),
    Column("created_at", Text, nullable=False),
)

movie_scenes = Table(
    "movie_scenes",
    scraper_metadata,
    Column("movie_id", Text, primary_key=True),
    Column("rank", Integer, primary_key=True),
    Column("rep_post_id", Text, nullable=False),
    Column("r2_key", Text, nullable=False),
    Column("posts", Integer, nullable=False),
    Column("authors", Integer, nullable=False),
    Column("discussions", Integer, nullable=False),
    Column("views", Integer, nullable=False),
    Column("first_at", Text),
    Column("last_at", Text),
    Column("cohesion", Float),
    Column("thumbs", Text),
    Column("samples", Text),
    Column("computed_at", Text, nullable=False),
)

movie_suggestions = Table(
    "movie_suggestions",
    scraper_metadata,
    Column("id", Text, primary_key=True),
    Column("source", Text, nullable=False),
    Column("source_id", Text, nullable=False),
    Column("title", Text, nullable=False),
    Column("original_title", Text),
    Column("title_key", Text),
    Column("release_date", Text),
    Column("distributor", Text),
    Column("country", Text),
    Column("origin", Text),
    Column("age_rating", Text),
    Column("duration_min", Integer),
    Column("genre", Text),
    Column("director", Text),
    Column("cast_json", Text),
    Column("description", Text),
    Column("poster_url", Text),
    Column("trailer_url", Text),
    Column("imdb_id", Text),
    Column("tmdb_id", Integer),
    Column("tmdb_synced_at", Text),
    Column("movie_id", Text),
    Column("status", Text, nullable=False, server_default="pending"),
    Column("conflicts_json", Text),
    Column("first_seen_at", Text, nullable=False),
    Column("updated_at", Text, nullable=False),
)

movie_tmdb = Table(
    "movie_tmdb",
    scraper_metadata,
    Column("movie_id", Text, primary_key=True),
    Column("tmdb_id", Integer),
    Column("release_date_vn", Text),
    Column("premiere_dates_json", Text),
    Column("backdrop_path", Text),
    Column("poster_path", Text),
    Column("trailer_key", Text),
    Column("trailer_name", Text),
    Column("cast_json", Text),
    Column("synced_at", Text, nullable=False),
)

movie_topics = Table(
    "movie_topics",
    scraper_metadata,
    Column("id", Text, primary_key=True),
    Column("movie_id", Text, nullable=False),
    Column("name", Text, nullable=False),
    Column("summary", Text),
    Column("centroid", Text, nullable=False),
    Column("comment_count", Integer, nullable=False),
    Column("samples", Text),
    Column("status", Text, nullable=False),
    Column("marged_info", Text),
    Column("name_locked", Integer, nullable=False),
    Column("first_seen_slot", Text),
    Column("created_at", Text, nullable=False),
    Column("updated_at", Text, nullable=False),
)

movies = Table(
    "movies",
    scraper_metadata,
    Column("id", Text, primary_key=True),
    Column("title", Text, nullable=False),
    Column("slug", Text, nullable=False),
    Column("enabled", Integer, nullable=False),
    Column("created_at", Text, nullable=False),
    Column("updated_at", Text, nullable=False),
    Column("released_at", Text),
    Column("poster_url", Text),
    Column("description", Text),
    Column("director", Text),
    Column("cast", Text),
    Column("distributor", Text),
    Column("premiere_event_date", Text),
    Column("age_rating", Text),
    Column("origin", Text),
    Column("preview_date", Text),
    Column("genre", Text),
    Column("aliases", Text, nullable=False),
    Column("aliases_removed", Text, nullable=False),
)

omar_comment_keywords = Table(
    "omar_comment_keywords",
    scraper_metadata,
    Column("keyword_id", Text, primary_key=True),
    Column("created_at", Text, nullable=False),
)

omar_comment_options = Table(
    "omar_comment_options",
    scraper_metadata,
    Column("key", Text, primary_key=True),
    Column("value", Text, nullable=False),
)

post_comment_value = Table(
    "post_comment_value",
    scraper_metadata,
    Column("post_id", Text, primary_key=True),
    Column("score", Integer, nullable=False),
    Column("kind", Text),
    Column("reason", Text),
    Column("judged_at", Text, nullable=False),
)

post_engagement_snapshots = Table(
    "post_engagement_snapshots",
    scraper_metadata,
    Column("id", Text, primary_key=True),
    Column("post_id", Text, nullable=False),
    Column("recorded_at", Text, nullable=False),
    Column("like_count", Integer, nullable=False),
    Column("reply_count", Integer, nullable=False),
    Column("repost_count", Integer, nullable=False),
    Column("quote_count", Integer, nullable=False),
    Column("reshare_count", Integer, nullable=False),
    Column("view_count", Integer, nullable=False),
)

post_transcripts = Table(
    "post_transcripts",
    scraper_metadata,
    Column("platform", Text, primary_key=True),
    Column("external_id", Text, primary_key=True),
    Column("language", Text),
    Column("generated", Integer),
    Column("text", Text, nullable=False),
    Column("char_count", Integer),
    Column("fetched_at", Text, nullable=False),
)

post_visuals = Table(
    "post_visuals",
    scraper_metadata,
    Column("post_id", Text, primary_key=True),
    Column("movie_id", Text, nullable=False),
    Column("platform", Text),
    Column("status", Text, nullable=False),
    Column("label", Text),
    Column("confidence", Float),
    Column("probs", Text),
    Column("r2_key", Text),
    Column("embedding", Text),
    Column("model", Text),
    Column("scored_at", Text, nullable=False),
)

posts = Table(
    "posts",
    scraper_metadata,
    Column("id", Text, primary_key=True),
    Column("movie_id", Text, nullable=False),
    Column("keyword_id", Text),
    Column("platform", Text, nullable=False),
    Column("external_id", Text, nullable=False),
    Column("url", Text),
    Column("author", Text),
    Column("content", Text),
    Column("media_json", Text),
    Column("posted_at", Text),
    Column("scraped_at", Text, nullable=False),
    Column("raw_json", Text),
    Column("like_count", Integer, nullable=False),
    Column("reply_count", Integer, nullable=False),
    Column("repost_count", Integer, nullable=False),
    Column("quote_count", Integer, nullable=False),
    Column("reshare_count", Integer, nullable=False),
    Column("view_count", Integer, nullable=False),
    Column("keyword_match", Integer, nullable=False),
    Column("relevance_label", Text),
    Column("relevance_confidence", Float),
    Column("relevance_labeled_at", Text),
    Column("sentiment", Text),
    Column("aspects", Text),
    Column("audience_stage", Text),
    Column("insights_classified_at", Text),
    Column("comments_crawled_at", Text),
    Column("comments_crawled_replies", Integer),
    Column("comments_crawl_reason", Text),
    Column("aspects_source", Text),
    Column("first_seen_at", Text),
    Column("sentiment_classified_at", Text),
    Column("comments_queued_at", Text),
    Column("comments_queued_replies", Integer),
    Column("comments_queued_run_id", Text),
    Column("trend_post", Integer, nullable=False),
    Column("sentiment_source", Text),
    Column("sentiment_confidence", Float),
    Column("reactions_json", Text),
    Column("collect_count", Integer),
)

priority_channels = Table(
    "priority_channels",
    scraper_metadata,
    Column("platform", Text, primary_key=True),
    Column("handle", Text, primary_key=True),
    Column("movie_id", Text),
    Column("source", Text),
    Column("requested_at", Text, nullable=False),
    Column("crawled_at", Text),
    Column("result", Text),
)

report_schedules = Table(
    "report_schedules",
    scraper_metadata,
    Column("movie_id", Text, primary_key=True),
    Column("next_report_date", Text),
    Column("requested_by", Text),
    Column("updated_at", Text),
    Column("last_run_for", Text),
    Column("last_run_at", Text),
    Column("last_result", Text),
    Column("next_report_time", Text),
)

scrape_request_logs = Table(
    "scrape_request_logs",
    scraper_metadata,
    Column("id", Text, primary_key=True),
    Column("run_id", Text, nullable=False),
    Column("run_item_id", Text),
    Column("movie_id", Text),
    Column("keyword_id", Text),
    Column("platform", Text, nullable=False),
    Column("keyword", Text, nullable=False),
    Column("sort", Text, nullable=False),
    Column("page_index", Integer, nullable=False),
    Column("cursor", Text),
    Column("results_count", Integer, nullable=False),
    Column("new_posts", Integer, nullable=False),
    Column("keyword_matches", Integer, nullable=False),
    Column("created_at", Text, nullable=False),
    Column("strategy", Text, nullable=False),
)

scrape_run_items = Table(
    "scrape_run_items",
    scraper_metadata,
    Column("id", Text, primary_key=True),
    Column("run_id", Text, nullable=False),
    Column("movie_id", Text, nullable=False),
    Column("platform", Text, nullable=False),
    Column("keyword_id", Text),
    Column("posts_found", Integer, nullable=False),
    Column("status", Text, nullable=False),
    Column("error", Text),
    Column("keyword_matches", Integer, nullable=False),
)

scrape_runs = Table(
    "scrape_runs",
    scraper_metadata,
    Column("id", Text, primary_key=True),
    Column("status", Text, nullable=False),
    Column("triggered_by", Text, nullable=False),
    Column("started_at", Text, nullable=False),
    Column("finished_at", Text),
    Column("error", Text),
)

scraper_settings = Table(
    "settings",
    scraper_metadata,
    Column("key", Text, primary_key=True),
    Column("value", Text, nullable=False),
)

shortvid_comment_keywords = Table(
    "shortvid_comment_keywords",
    scraper_metadata,
    Column("keyword_id", Text, primary_key=True),
    Column("created_at", Text, nullable=False),
)

shortvid_comment_options = Table(
    "shortvid_comment_options",
    scraper_metadata,
    Column("key", Text, primary_key=True),
    Column("value", Text, nullable=False),
)

shortvid_search_queries = Table(
    "shortvid_search_queries",
    scraper_metadata,
    Column("id", Text, primary_key=True),
    Column("movie_id", Text, nullable=False),
    Column("query", Text, nullable=False),
    Column("created_at", Text, nullable=False),
    Column("source", Text),
)

shortvid_video_stats = Table(
    "shortvid_video_stats",
    scraper_metadata,
    Column("video_id", Text, nullable=False),
    Column("movie_id", Text),
    Column("at", Text, nullable=False),
    Column("views", Integer),
    Column("likes", Integer),
    Column("comments", Integer),
    Column("shares", Integer),
)

social_topic_reports = Table(
    "social_topic_reports",
    scraper_metadata,
    Column("id", Text, primary_key=True),
    Column("movie_id", Text, nullable=False),
    Column("dashboard_data_json", Text, nullable=False),
    Column("comment_count", Integer, nullable=False),
    Column("kira_model", Text),
    Column("generated_at", Text, nullable=False),
    Column("post_count", Integer, nullable=False),
)

source_page_decisions = Table(
    "source_page_decisions",
    scraper_metadata,
    Column("url", Text, primary_key=True),
    Column("verdict", Text, nullable=False),
    Column("movie_id", Text),
    Column("confidence", Integer),
    Column("reason", Text),
    Column("decided_at", Text, nullable=False),
)

source_pages = Table(
    "source_pages",
    scraper_metadata,
    Column("id", Text, primary_key=True),
    Column("platform", Text, nullable=False),
    Column("url", Text, nullable=False),
    Column("page_id", Text),
    Column("name", Text),
    Column("movie_id", Text),
    Column("enabled", Integer, nullable=False),
    Column("last_queued_at", Text),
    Column("created_at", Text, nullable=False),
    Column("added_by", Text),
    Column("ai_reason", Text),
    Column("quiet_runs", Integer, nullable=False),
)

stats_keyword_daily = Table(
    "stats_keyword_daily",
    scraper_metadata,
    Column("day", Text, primary_key=True),
    Column("keyword_id", Text, primary_key=True),
    Column("platform", Text, nullable=False),
    Column("posts", Integer, nullable=False),
    Column("comments", Integer, nullable=False),
    Column("last_scraped_at", Text),
)

stats_platform_daily = Table(
    "stats_platform_daily",
    scraper_metadata,
    Column("day", Text, primary_key=True),
    Column("platform", Text, primary_key=True),
    Column("posts", Integer, nullable=False),
    Column("comments", Integer, nullable=False),
    Column("last_scraped_at", Text),
)

tiktok_hashtag_stats = Table(
    "tiktok_hashtag_stats",
    scraper_metadata,
    Column("day", Text, primary_key=True),
    Column("keyword_id", Text, primary_key=True),
    Column("movie_id", Text, nullable=False),
    Column("hashtag", Text, nullable=False),
    Column("hashtag_id", Text),
    Column("video_count", Integer, nullable=False),
    Column("view_count", Integer, nullable=False),
    Column("captured_at", Text, nullable=False),
)

tikwm_api_keys = Table(
    "tikwm_api_keys",
    scraper_metadata,
    Column("id", Text, primary_key=True),
    Column("api_key", Text, nullable=False),
    Column("label", Text, nullable=False),
    Column("enabled", Integer, nullable=False),
    Column("quota", Integer),
    Column("used_quota", Integer),
    Column("quota_remaining", Integer),
    Column("plan_name", Text),
    Column("quota_reset_at", Text),
    Column("last_checked_at", Text),
    Column("created_at", Text, nullable=False),
)

topics_snapshots = Table(
    "topics_snapshots",
    scraper_metadata,
    Column("movie_id", Text, primary_key=True),
    Column("measured_for", Text, primary_key=True),
    Column("topic_id", Text, primary_key=True),
    Column("comments", Integer, nullable=False),
    Column("new_comments", Integer, nullable=False),
    Column("positive", Integer, nullable=False),
    Column("negative", Integer, nullable=False),
)

tracked_posts = Table(
    "tracked_posts",
    scraper_metadata,
    Column("id", Text, primary_key=True),
    Column("movie_id", Text, nullable=False),
    Column("sheet_url", Text),
    Column("platform", Text, nullable=False),
    Column("url", Text, nullable=False),
    Column("url_key", Text, nullable=False),
    Column("page", Text),
    Column("posted_date", Text),
    Column("phase", Text),
    Column("grp", Text),
    Column("sheet_reacts", Integer),
    Column("sheet_comments", Integer),
    Column("sheet_shares", Integer),
    Column("sheet_views", Integer),
    Column("crawlable", Integer, nullable=False),
    Column("external_id", Text),
    Column("match_kind", Text),
    Column("status", Text, nullable=False),
    Column("created_at", Text, nullable=False),
    Column("last_queued_at", Text),
)

youtube_hashtag_stats = Table(
    "youtube_hashtag_stats",
    scraper_metadata,
    Column("day", Text, primary_key=True),
    Column("keyword_id", Text, primary_key=True),
    Column("movie_id", Text, nullable=False),
    Column("hashtag", Text, nullable=False),
    Column("video_count", Integer, nullable=False),
    Column("channel_count", Integer, nullable=False),
    Column("captured_at", Text, nullable=False),
)


# Database app

actor_buzz_daily = Table(
    "actor_buzz_daily",
    app_metadata,
    Column("movie_id", Text, primary_key=True),
    Column("actor", Text, primary_key=True),
    Column("platform", Text, primary_key=True),
    Column("day", Text, primary_key=True),
    Column("own", Integer, nullable=False),
    Column("community", Integer, nullable=False),
    Column("comments", Integer, nullable=False),
)

actor_buzz_daily_v2 = Table(
    "actor_buzz_daily_v2",
    app_metadata,
    Column("movie_id", Text, primary_key=True),
    Column("actor", Text, primary_key=True),
    Column("platform", Text, primary_key=True),
    Column("day", Text, primary_key=True),
    Column("seen_lag", Integer, primary_key=True),
    Column("own", Integer, nullable=False),
    Column("community", Integer, nullable=False),
    Column("comments", Integer, nullable=False),
)

actor_buzz_state = Table(
    "actor_buzz_state",
    app_metadata,
    Column("movie_id", Text, primary_key=True),
    Column("computed_at", Text, nullable=False),
    Column("ok", Integer, nullable=False),
    Column("error", Text),
    Column("version", Integer, nullable=False),
)

actor_photos = Table(
    "actor_photos",
    app_metadata,
    Column("key", Text, primary_key=True),
    Column("name", Text, nullable=False),
    Column("tmdb_id", Integer),
    Column("profile_path", Text),
    Column("checked_at", Text, nullable=False),
    Column("source", Text),
    Column("r2_key", Text),
)

audit_log = Table(
    "audit_log",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("at", Text, nullable=False),
    Column("event", Text, nullable=False),
    Column("level", Text, nullable=False),
    Column("user_id", Text),
    Column("project_id", Text),
    Column("ip", Text),
    Column("req_id", Text),
    Column("fields", Text, nullable=False),
)

auth_tokens = Table(
    "auth_tokens",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("email", Text, nullable=False),
    Column("kind", Text, nullable=False),
    Column("token_hash", Text, nullable=False),
    Column("expires_at", Text, nullable=False),
    Column("used_at", Text),
    Column("created_by", Text),
    Column("created_at", Text),
)

author_ai_review = Table(
    "author_ai_review",
    app_metadata,
    Column("handle", Text, primary_key=True),
    Column("platform", Text),
    Column("movie_id", Text),
    Column("tier", Text),
    Column("confidence", Integer),
    Column("reason", Text),
    Column("model", Text),
    Column("applied", Integer, nullable=False),
    Column("reviewed_at", Text, nullable=False),
)

author_ai_state = Table(
    "author_ai_state",
    app_metadata,
    Column("movie_id", Text, primary_key=True),
    Column("next_at", Text, nullable=False),
    Column("error", Text),
)

author_classifications = Table(
    "author_classifications",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("platform", Text),
    Column("handle", Text, nullable=False),
    Column("tier", Text, nullable=False),
    Column("created_at", Float),
)

author_rule_log = Table(
    "author_rule_log",
    app_metadata,
    Column("handle", Text, primary_key=True),
    Column("platform", Text),
    Column("movie_id", Text),
    Column("tier", Text, nullable=False),
    Column("reason", Text),
    Column("source", Text, nullable=False),
    Column("applied_at", Text, nullable=False),
)

dejaview_analyses = Table(
    "dejaview_analyses",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("title", Text, nullable=False),
    Column("brief_json", Text),
    Column("files_json", Text, nullable=False),
    Column("script_text", Text),
    Column("script_truncated", Integer, nullable=False),
    Column("status", Text, nullable=False),
    Column("report_md", Text),
    Column("error", Text),
    Column("model", Text),
    Column("created_by", Text),
    Column("created_at", Text, nullable=False),
    Column("started_at", Text),
    Column("completed_at", Text),
    Column("attempts", Integer, nullable=False),
    Column("lease_until", Text),
    Column("model_ref", Text),
    Column("draft_md", Text),
    Column("progress_json", Text),
    Column("documents_json", Text),
    Column("report_base_md", Text),
)

dejaview_messages = Table(
    "dejaview_messages",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("analysis_id", Text, nullable=False),
    Column("role", Text, nullable=False),
    Column("content", Text, nullable=False),
    Column("attachments_json", Text, nullable=False),
    Column("attachment_text", Text),
    Column("applied_json", Text, nullable=False),
    Column("model", Text),
    Column("created_by", Text),
    Column("created_at", Text, nullable=False),
)

dejaview_report_updates = Table(
    "dejaview_report_updates",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("analysis_id", Text, nullable=False),
    Column("message_id", Text, nullable=False),
    Column("update_index", Integer, nullable=False),
    Column("heading", Text, nullable=False),
    Column("markdown", Text, nullable=False),
    Column("created_by", Text),
    Column("created_at", Text, nullable=False),
    Column("find_text", Text),
)

frame_comments = Table(
    "frame_comments",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("file_id", Text, nullable=False),
    Column("parent_id", Text),
    Column("author_id", Text, nullable=False),
    Column("body", Text, nullable=False),
    Column("x", Float),
    Column("y", Float),
    Column("time_ms", Integer),
    Column("resolved", Integer, nullable=False),
    Column("created_at", Text, nullable=False),
    Column("updated_at", Text, nullable=False),
)

frame_drives = Table(
    "frame_drives",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("name", Text, nullable=False),
    Column("file_count", Integer),
    Column("synced_count", Integer),
    Column("last_scanned_at", Text),
    Column("created_at", Text),
    Column("project_id", Text),
    Column("owner_id", Text),
    Column("general_access", Text, nullable=False),
    Column("general_role", Text, nullable=False),
    Column("missing_at", Text),
    Column("writable", Integer),
    Column("frame_project_id", Text),
)

frame_files = Table(
    "frame_files",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("drive_id", Text, nullable=False),
    Column("folder_id", Text),
    Column("name", Text, nullable=False),
    Column("mime_type", Text, nullable=False),
    Column("path", Text, nullable=False),
    Column("thumbnail_url", Text),
    Column("r2_key", Text),
    Column("r2_synced_at", Text),
    Column("file_size", Integer),
    Column("google_modified_at", Text),
    Column("created_at", Text),
    Column("updated_at", Text),
    Column("kind", Text),
    Column("taken_at", Text),
    Column("width", Integer),
    Column("height", Integer),
    Column("duration_ms", Integer),
    Column("meta_json", Text),
    Column("thumb_key", Text),
)

frame_folders = Table(
    "frame_folders",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("drive_id", Text, nullable=False),
    Column("parent_id", Text),
    Column("name", Text, nullable=False),
    Column("path", Text, nullable=False),
    Column("scanned", Integer),
)

frame_projects = Table(
    "frame_projects",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("name", Text, nullable=False),
    Column("org_id", Text),
    Column("created_by", Text),
    Column("created_at", Text, nullable=False),
)

frame_reviews = Table(
    "frame_reviews",
    app_metadata,
    Column("file_id", Text, primary_key=True),
    Column("status", Text, nullable=False),
    Column("updated_by", Text),
    Column("updated_at", Text, nullable=False),
)

frame_shares = Table(
    "frame_shares",
    app_metadata,
    Column("drive_id", Text, primary_key=True),
    Column("user_id", Text, primary_key=True),
    Column("role", Text, nullable=False),
    Column("added_by", Text),
    Column("added_at", Text, nullable=False),
)

frame_stars = Table(
    "frame_stars",
    app_metadata,
    Column("file_id", Text, primary_key=True),
    Column("drive_id", Text, nullable=False),
    Column("starred_by", Text),
    Column("starred_at", Text, nullable=False),
)

invitations = Table(
    "invitations",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("email", Text, nullable=False),
    Column("role", Text, nullable=False),
    Column("organization_id", Text),
    Column("project_id", Text),
    Column("product_access", Text),
    Column("invited_by", Text),
    Column("status", Text, nullable=False),
    Column("created_at", Float),
    Column("accepted_at", Float),
)

koc_evaluations = Table(
    "koc_evaluations",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("username", Text, nullable=False),
    Column("reference_post_id", Text),
    Column("list_name", Text),
    Column("price", Float),
    Column("trust_score", Float),
    Column("trust_reasoning", Text),
    Column("fit_score", Float),
    Column("fit_reasoning", Text),
    Column("industry_fit_score", Float),
    Column("my_campaign_score", Float),
    Column("cpv", Float),
    Column("cpe", Float),
    Column("efficiency_rank", Integer),
    Column("baseline_stats", Text),
    Column("post_stats", Text),
    Column("industry_post_ids", Text),
    Column("my_post_ids", Text),
    Column("stats_snapshot", Text),
    Column("created_at", Text),
)

magic_links = Table(
    "magic_links",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("email", Text, nullable=False),
    Column("token", Text, nullable=False),
    Column("expires_at", Float, nullable=False),
    Column("used_at", Float),
    Column("created_at", Float),
)

mcp_user_tokens = Table(
    "mcp_user_tokens",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("user_id", Text, nullable=False),
    Column("name", Text, nullable=False),
    Column("token_prefix", Text, nullable=False),
    Column("token_hash", Text, nullable=False),
    Column("scopes", Text, nullable=False),
    Column("expires_at", Integer, nullable=False),
    Column("revoked_at", Integer),
    Column("last_used_at", Integer),
    Column("created_by", Text),
    Column("created_at", Integer, nullable=False),
    Column("updated_at", Integer, nullable=False),
)

media_face_rejects = Table(
    "media_face_rejects",
    app_metadata,
    Column("face_id", Text, primary_key=True),
    Column("person_id", Text, primary_key=True),
)

media_face_scans = Table(
    "media_face_scans",
    app_metadata,
    Column("file_id", Text, primary_key=True),
    Column("google_modified_at", Text),
    Column("model", Text, nullable=False),
    Column("face_count", Integer, nullable=False),
    Column("scanned_at", Text, nullable=False),
)

media_faces = Table(
    "media_faces",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("file_id", Text, nullable=False),
    Column("project_id", Text, nullable=False),
    Column("bbox", Text, nullable=False),
    Column("t_start_ms", Integer),
    Column("t_end_ms", Integer),
    Column("det_score", Float),
    Column("blur", Float),
    Column("yaw", Float),
    Column("pitch", Float),
    Column("profile", Integer, nullable=False),
    Column("quality", Float),
    Column("is_core", Integer, nullable=False),
    Column("embedding", Text, nullable=False),
    Column("person_id", Text),
    Column("assign_source", Text),
    Column("assign_score", Float),
    Column("created_at", Text, nullable=False),
)

media_people = Table(
    "media_people",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("project_id", Text, nullable=False),
    Column("name", Text),
    Column("cover_face_id", Text),
    Column("face_count", Integer, nullable=False),
    Column("hidden", Integer, nullable=False),
    Column("created_at", Text, nullable=False),
    Column("updated_at", Text, nullable=False),
)

movie_cast_profiles = Table(
    "movie_cast_profiles",
    app_metadata,
    Column("movie_id", Text, primary_key=True),
    Column("position", Integer, nullable=False),
    Column("name", Text, primary_key=True),
    Column("aliases", Text),
    Column("characters", Text),
    Column("hashtags", Text),
    Column("handles", Text),
    Column("updated_at", Text),
    Column("updated_by", Text),
)

organization_members = Table(
    "organization_members",
    app_metadata,
    Column("organization_id", Text, primary_key=True),
    Column("user_id", Text, primary_key=True),
    Column("added_by", Text),
    Column("added_at", Float),
    Column("product_access", Text),
)

organizations = Table(
    "organizations",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("name", Text, nullable=False),
    Column("description", Text),
    Column("logo_r2_key", Text),
    Column("created_by", Text, nullable=False),
    Column("created_at", Float),
    Column("updated_at", Float),
)

pdf_exports = Table(
    "pdf_exports",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("user_id", Text, nullable=False),
    Column("user_email", Text),
    Column("page", Text, nullable=False),
    Column("title", Text, nullable=False),
    Column("detail", Text),
    Column("r2_key", Text, nullable=False),
    Column("size", Integer, nullable=False),
    Column("created_at", Text, nullable=False),
)

project_members = Table(
    "project_members",
    app_metadata,
    Column("project_id", Text, primary_key=True),
    Column("user_id", Text, primary_key=True),
    Column("added_by", Text),
    Column("added_at", Float),
)

project_organizations = Table(
    "project_organizations",
    app_metadata,
    Column("project_id", Text, primary_key=True),
    Column("organization_id", Text, primary_key=True),
    Column("added_at", Float),
)

projects = Table(
    "projects",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("name", Text, nullable=False),
    Column("description", Text),
    Column("logo_r2_key", Text),
    Column("created_by", Text, nullable=False),
    Column("status", Text, nullable=False),
    Column("created_at", Float),
    Column("updated_at", Float),
    Column("command_movie_id", Text),
)

refresh_tokens = Table(
    "refresh_tokens",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("family_id", Text, nullable=False),
    Column("user_id", Text, nullable=False),
    Column("token_hash", Text, nullable=False),
    Column("absolute_expires_at", Text, nullable=False),
    Column("used_at", Text),
    Column("user_agent", Text),
    Column("ip", Text),
    Column("created_at", Text),
)

sessions = Table(
    "sessions",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("user_id", Text, nullable=False),
    Column("expires_at", Float, nullable=False),
    Column("created_at", Float),
)

social_analyses = Table(
    "social_analyses",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("movie_ids", Text, nullable=False),
    Column("movie_titles", Text, nullable=False),
    Column("from_date", Text, nullable=False),
    Column("to_date", Text, nullable=False),
    Column("analysis_json", Text, nullable=False),
    Column("model", Text, nullable=False),
    Column("post_count", Integer, nullable=False),
    Column("created_by", Text),
    Column("created_at", Text, nullable=False),
)

social_connections = Table(
    "social_connections",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("project_id", Text, nullable=False),
    Column("platform", Text, nullable=False),
    Column("external_id", Text, nullable=False),
    Column("name", Text, nullable=False),
    Column("handle", Text),
    Column("avatar_url", Text),
    Column("access_token_sealed", Text, nullable=False),
    Column("refresh_token_sealed", Text),
    Column("expires_at", Integer),
    Column("scopes", Text),
    Column("status", Text, nullable=False),
    Column("last_error", Text),
    Column("connected_by", Text),
    Column("created_at", Text),
    Column("updated_at", Text),
    Column("connected_user_id", Text),
)

social_inbox_hidden = Table(
    "social_inbox_hidden",
    app_metadata,
    Column("project_id", Text, primary_key=True),
    Column("message_id", Text, primary_key=True),
    Column("conversation_id", Text, nullable=False),
    Column("auto", Integer, nullable=False),
    Column("reason", Text),
    Column("hidden_by", Text),
    Column("created_at", Text),
)

social_inbox_labels = Table(
    "social_inbox_labels",
    app_metadata,
    Column("project_id", Text, primary_key=True),
    Column("message_id", Text, primary_key=True),
    Column("category", Text, nullable=False),
    Column("needs_reply", Integer, nullable=False),
    Column("confidence", Float),
    Column("labeled_at", Text),
)

social_inbox_seen = Table(
    "social_inbox_seen",
    app_metadata,
    Column("project_id", Text, primary_key=True),
    Column("message_id", Text, primary_key=True),
    Column("conversation_id", Text, nullable=False),
    Column("seen_by", Text),
    Column("seen_at", Text),
)

social_inbox_state = Table(
    "social_inbox_state",
    app_metadata,
    Column("project_id", Text, primary_key=True),
    Column("conversation_id", Text, primary_key=True),
    Column("status", Text, nullable=False),
    Column("tags", Text, nullable=False),
    Column("assignee", Text),
    Column("note", Text),
    Column("updated_by", Text),
    Column("updated_at", Text),
)

social_inbox_templates = Table(
    "social_inbox_templates",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("project_id", Text, nullable=False),
    Column("title", Text, nullable=False),
    Column("body", Text, nullable=False),
    Column("created_by", Text),
    Column("created_at", Text),
    Column("updated_at", Text),
)

social_media_library = Table(
    "social_media_library",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("project_id", Text, nullable=False),
    Column("url", Text, nullable=False),
    Column("name", Text),
    Column("content_type", Text),
    Column("size", Integer),
    Column("created_by", Text),
    Column("created_at", Text),
    Column("hidden", Integer, nullable=False),
)

social_posts = Table(
    "social_posts",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("project_id", Text, nullable=False),
    Column("data", Text, nullable=False),
    Column("scheduled_at", Text),
    Column("created_by", Text),
    Column("created_at", Text),
    Column("updated_at", Text),
)

social_publish_settings = Table(
    "social_publish_settings",
    app_metadata,
    Column("project_id", Text, primary_key=True),
    Column("require_approval", Integer, nullable=False),
    Column("updated_by", Text),
    Column("updated_at", Text),
)

social_webhook_events = Table(
    "social_webhook_events",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("platform", Text, nullable=False),
    Column("external_id", Text, nullable=False),
    Column("field", Text, nullable=False),
    Column("item", Text),
    Column("verb", Text),
    Column("payload", Text, nullable=False),
    Column("received_at", Text),
)

user_notifications = Table(
    "user_notifications",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("user_id", Text, nullable=False),
    Column("project_id", Text),
    Column("kind", Text, nullable=False),
    Column("title", Text, nullable=False),
    Column("body", Text),
    Column("link", Text),
    Column("created_at", Text, nullable=False),
    Column("params", Text),
)

users = Table(
    "users",
    app_metadata,
    Column("id", Text, primary_key=True),
    Column("email", Text, nullable=False),
    Column("name", Text),
    Column("company", Text),
    Column("created_at", Float),
    Column("updated_at", Float),
    Column("role", Text, nullable=False),
    Column("status", Text, nullable=False),
    Column("password_hash", Text),
    Column("password_updated_at", Text),
    Column("avatar_key", Text),
    Column("phone", Text),
    Column("job_title", Text),
    Column("preferences", Text),
)


# Database config

account_events = Table(
    "account_events",
    config_metadata,
    Column("id", Integer, primary_key=True),
    Column("at", Text, nullable=False),
    Column("platform", Text, nullable=False),
    Column("account_key", Text, nullable=False),
    Column("event", Text, nullable=False),
    Column("details", Text, nullable=False),
)

ai_accuracy_runs = Table(
    "ai_accuracy_runs",
    config_metadata,
    Column("id", Integer, primary_key=True),
    Column("labeled_at", Text, nullable=False),
    Column("sample_size", Integer, nullable=False),
    Column("metrics", Text, nullable=False),
    Column("note", Text),
    Column("created_at", Text, nullable=False),
)

ai_providers = Table(
    "ai_providers",
    config_metadata,
    Column("key", Text, primary_key=True),
    Column("base_url", Text, nullable=False),
    Column("api_key", Text, nullable=False),
    Column("model", Text, nullable=False),
    Column("reasoning_effort", Text, nullable=False),
    Column("updated_at", Text, nullable=False),
)

ai_settings = Table(
    "ai_settings",
    config_metadata,
    Column("id", Integer, primary_key=True),
    Column("enabled", Integer, nullable=False),
    Column("model", Text, nullable=False),
    Column("prompts", Text, nullable=False),
    Column("active_provider", Text, nullable=False),
    Column("updated_at", Text, nullable=False),
)

cleanup_run_history = Table(
    "cleanup_run_history",
    config_metadata,
    Column("id", Integer, primary_key=True),
    Column("started_at", Text, nullable=False),
    Column("finished_at", Text),
    Column("dry_run", Integer, nullable=False),
    Column("triggered_by", Text, nullable=False),
    Column("posts_deleted", Integer, nullable=False),
    Column("comments_deleted", Integer, nullable=False),
    Column("snapshots_deleted", Integer, nullable=False),
    Column("batches", Integer, nullable=False),
    Column("remaining_posts", Integer),
    Column("error", Text),
)

cleanup_settings = Table(
    "cleanup_settings",
    config_metadata,
    Column("id", Integer, primary_key=True),
    Column("settings", Text, nullable=False),
    Column("updated_at", Text, nullable=False),
)

comment_crawl_schedules = Table(
    "comment_crawl_schedules",
    config_metadata,
    Column("platform", Text, primary_key=True),
    Column("run_time", Text, nullable=False),
    Column("enabled", Integer, nullable=False),
    Column("top_n", Integer, nullable=False),
    Column("last_triggered_date", Text),
    Column("updated_at", Text, nullable=False),
)

crawl_schedules = Table(
    "crawl_schedules",
    config_metadata,
    Column("platform", Text, primary_key=True),
    Column("run_time", Text, nullable=False),
    Column("enabled", Integer, nullable=False),
    Column("last_triggered_date", Text),
    Column("nurture_before", Integer, nullable=False),
    Column("nurture_after", Integer, nullable=False),
    Column("updated_at", Text, nullable=False),
)

discovery_settings = Table(
    "discovery_settings",
    config_metadata,
    Column("id", Integer, primary_key=True),
    Column("enabled", Integer, nullable=False),
    Column("updated_at", Text, nullable=False),
)

external_api_keys = Table(
    "external_api_keys",
    config_metadata,
    Column("name", Text, primary_key=True),
    Column("api_key", Text, nullable=False),
    Column("updated_at", Text, nullable=False),
)

filter_keywords = Table(
    "filter_keywords",
    config_metadata,
    Column("id", Integer, primary_key=True),
    Column("keyword", Text, nullable=False),
    Column("category", Text, nullable=False),
    Column("enabled", Integer, nullable=False),
    Column("created_at", Text, nullable=False),
    Column("updated_at", Text, nullable=False),
)

omar_api_settings = Table(
    "omar_api_settings",
    config_metadata,
    Column("id", Integer, primary_key=True),
    Column("api_key", Text, nullable=False),
    Column("requests_per_minute", Integer, nullable=False),
    Column("daily_requests", Integer, nullable=False),
    Column("concurrency", Integer, nullable=False),
    Column("updated_at", Text, nullable=False),
)

platform_accounts = Table(
    "platform_accounts",
    config_metadata,
    Column("id", Integer, primary_key=True),
    Column("platform", Text, nullable=False),
    Column("account_id", Text, nullable=False),
    Column("password", Text, nullable=False),
    Column("totp_secret", Text, nullable=False),
    Column("cookie", Text, nullable=False),
    Column("token", Text, nullable=False),
    Column("email", Text, nullable=False),
    Column("email_password", Text, nullable=False),
    Column("enabled", Integer, nullable=False),
    Column("created_at", Text, nullable=False),
    Column("updated_at", Text, nullable=False),
    Column("last_checked_at", Text),
    Column("last_check_status", Text),
    Column("last_check_note", Text),
    Column("status", Text, nullable=False),
    Column("cooldown_until", Text),
    Column("consecutive_failures", Integer, nullable=False),
    Column("last_used_at", Text),
    Column("nurture_only", Integer, nullable=False),
    Column("pool_id", Text),
    Column("session_host", Text),
)

platform_proxies = Table(
    "platform_proxies",
    config_metadata,
    Column("id", Integer, primary_key=True),
    Column("platform", Text, nullable=False),
    Column("proxy_url", Text, nullable=False),
    Column("username", Text, nullable=False),
    Column("password", Text, nullable=False),
    Column("login_use_proxy", Integer, nullable=False),
    Column("enabled", Integer, nullable=False),
    Column("created_at", Text, nullable=False),
    Column("updated_at", Text, nullable=False),
    Column("status", Text, nullable=False),
    Column("cooldown_until", Text),
    Column("consecutive_failures", Integer, nullable=False),
    Column("last_used_at", Text),
    Column("ip_type", Text, nullable=False),
    Column("provider_key", Text),
    Column("provider_ref", Text),
    Column("pool_id", Text),
)

proxy_pools = Table(
    "proxy_pools",
    config_metadata,
    Column("id", Text, primary_key=True),
    Column("name", Text, nullable=False),
    Column("platform", Text, nullable=False),
    Column("note", Text),
    Column("created_at", Text, nullable=False),
    Column("updated_at", Text, nullable=False),
)

proxy_providers = Table(
    "proxy_providers",
    config_metadata,
    Column("key", Text, primary_key=True),
    Column("api_url", Text, nullable=False),
    Column("token", Text, nullable=False),
    Column("updated_at", Text, nullable=False),
    Column("last_used_at", Text),
    Column("last_status", Text),
)

proxy_settings = Table(
    "proxy_settings",
    config_metadata,
    Column("id", Integer, primary_key=True),
    Column("settings", Text, nullable=False),
    Column("updated_at", Text, nullable=False),
)

config_settings = Table(
    "settings",
    config_metadata,
    Column("id", Text, primary_key=True),
    Column("key", Text, nullable=False),
    Column("value", Text, nullable=False),
    Column("updated_by", Text),
    Column("created_at", Text),
    Column("updated_at", Text),
)


# Bảng -> alias database (đối số `database=` của d1_query/d1_exec), khoá là tên biến Python.
TABLE_DATABASE = {
    "ai_runtime": "scraper",
    "apidirect_api_keys": "scraper",
    "attack_history": "scraper",
    "attack_signals": "scraper",
    "author_reputation": "scraper",
    "channel_profiles": "scraper",
    "comment_cluster_members": "scraper",
    "comment_cluster_topics": "scraper",
    "comments": "scraper",
    "hashtag_ai_decisions": "scraper",
    "keywords": "scraper",
    "movie_aspect_daily": "scraper",
    "movie_comment_daily": "scraper",
    "movie_comment_daily_v2": "scraper",
    "movie_comment_group_daily": "scraper",
    "movie_comment_hourly": "scraper",
    "movie_events": "scraper",
    "movie_measure_settings": "scraper",
    "movie_measurements": "scraper",
    "movie_phases": "scraper",
    "movie_post_daily": "scraper",
    "movie_post_daily_shadow": "scraper",
    "movie_post_rollup_days": "scraper",
    "movie_post_rollup_days_shadow": "scraper",
    "movie_press_reviews": "scraper",
    "movie_scene_labels": "scraper",
    "movie_scenes": "scraper",
    "movie_suggestions": "scraper",
    "movie_tmdb": "scraper",
    "movie_topics": "scraper",
    "movies": "scraper",
    "omar_comment_keywords": "scraper",
    "omar_comment_options": "scraper",
    "post_comment_value": "scraper",
    "post_engagement_snapshots": "scraper",
    "post_transcripts": "scraper",
    "post_visuals": "scraper",
    "posts": "scraper",
    "priority_channels": "scraper",
    "report_schedules": "scraper",
    "scrape_request_logs": "scraper",
    "scrape_run_items": "scraper",
    "scrape_runs": "scraper",
    "scraper_settings": "scraper",
    "shortvid_comment_keywords": "scraper",
    "shortvid_comment_options": "scraper",
    "shortvid_search_queries": "scraper",
    "shortvid_video_stats": "scraper",
    "social_topic_reports": "scraper",
    "source_page_decisions": "scraper",
    "source_pages": "scraper",
    "stats_keyword_daily": "scraper",
    "stats_platform_daily": "scraper",
    "tiktok_hashtag_stats": "scraper",
    "tikwm_api_keys": "scraper",
    "topics_snapshots": "scraper",
    "tracked_posts": "scraper",
    "youtube_hashtag_stats": "scraper",
    "actor_buzz_daily": "app",
    "actor_buzz_daily_v2": "app",
    "actor_buzz_state": "app",
    "actor_photos": "app",
    "audit_log": "app",
    "auth_tokens": "app",
    "author_ai_review": "app",
    "author_ai_state": "app",
    "author_classifications": "app",
    "author_rule_log": "app",
    "dejaview_analyses": "app",
    "dejaview_messages": "app",
    "dejaview_report_updates": "app",
    "frame_comments": "app",
    "frame_drives": "app",
    "frame_files": "app",
    "frame_folders": "app",
    "frame_projects": "app",
    "frame_reviews": "app",
    "frame_shares": "app",
    "frame_stars": "app",
    "invitations": "app",
    "koc_evaluations": "app",
    "magic_links": "app",
    "mcp_user_tokens": "app",
    "media_face_rejects": "app",
    "media_face_scans": "app",
    "media_faces": "app",
    "media_people": "app",
    "movie_cast_profiles": "app",
    "organization_members": "app",
    "organizations": "app",
    "pdf_exports": "app",
    "project_members": "app",
    "project_organizations": "app",
    "projects": "app",
    "refresh_tokens": "app",
    "sessions": "app",
    "social_analyses": "app",
    "social_connections": "app",
    "social_inbox_hidden": "app",
    "social_inbox_labels": "app",
    "social_inbox_seen": "app",
    "social_inbox_state": "app",
    "social_inbox_templates": "app",
    "social_media_library": "app",
    "social_posts": "app",
    "social_publish_settings": "app",
    "social_webhook_events": "app",
    "user_notifications": "app",
    "users": "app",
    "account_events": "config",
    "ai_accuracy_runs": "config",
    "ai_providers": "config",
    "ai_settings": "config",
    "cleanup_run_history": "config",
    "cleanup_settings": "config",
    "comment_crawl_schedules": "config",
    "crawl_schedules": "config",
    "discovery_settings": "config",
    "external_api_keys": "config",
    "filter_keywords": "config",
    "omar_api_settings": "config",
    "platform_accounts": "config",
    "platform_proxies": "config",
    "proxy_pools": "config",
    "proxy_providers": "config",
    "proxy_settings": "config",
    "config_settings": "config",
}


def database_of(table: Table) -> str:
    """Alias database của một Table sinh ra (scraper / app / config)."""
    for database, metadata in (
        ("scraper", scraper_metadata),
        ("app", app_metadata),
        ("config", config_metadata),
    ):
        if table.metadata is metadata:
            return database
    raise KeyError(f"Table is not in generated_tables: {table.name}")

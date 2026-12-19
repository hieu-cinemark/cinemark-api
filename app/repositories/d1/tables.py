"""Bảng D1 dùng chung để dựng query bằng SQLAlchemy Core (xem sql.py). Không còn khai cột tay: mỗi tên ở đây trỏ tới Table
sinh tự động trong generated_tables.py (đủ cột, đọc từ D1 thật; nguồn khai báo là Drizzle ở cinemark/apps/api/src/schema).
Muốn thêm/đổi cột: sửa Drizzle + migration bên cinemark, rồi chạy `python -m scripts.tools.gen_d1_tables`. Mọi bảng D1 dùng
trong app đều đã chuyển về đây (không còn tự khai `Table(...)` riêng trong từng module)."""

from __future__ import annotations

from app.repositories.d1 import generated_tables

ENGAGEMENT_COLUMNS = ("like_count", "reply_count", "repost_count", "quote_count", "reshare_count", "view_count")

movies = generated_tables.movies
movie_suggestions = generated_tables.movie_suggestions
keywords = generated_tables.keywords
posts = generated_tables.posts
author_reputation = generated_tables.author_reputation
post_engagement_snapshots = generated_tables.post_engagement_snapshots
comments = generated_tables.comments
social_topic_reports = generated_tables.social_topic_reports
channel_profiles = generated_tables.channel_profiles
post_transcripts = generated_tables.post_transcripts
movie_press_reviews = generated_tables.movie_press_reviews
tiktok_hashtag_stats = generated_tables.tiktok_hashtag_stats
youtube_hashtag_stats = generated_tables.youtube_hashtag_stats
movie_comment_hourly = generated_tables.movie_comment_hourly
attack_signals = generated_tables.attack_signals
attack_history = generated_tables.attack_history
hashtag_ai_decisions = generated_tables.hashtag_ai_decisions
omar_comment_keywords = generated_tables.omar_comment_keywords
omar_comment_options = generated_tables.omar_comment_options
priority_channels = generated_tables.priority_channels
report_schedules = generated_tables.report_schedules
ai_runtime = generated_tables.ai_runtime
stats_platform_daily = generated_tables.stats_platform_daily
stats_keyword_daily = generated_tables.stats_keyword_daily
source_pages = generated_tables.source_pages
source_page_decisions = generated_tables.source_page_decisions
author_classifications = generated_tables.author_classifications
author_ai_review = generated_tables.author_ai_review
author_ai_state = generated_tables.author_ai_state
tracked_posts = generated_tables.tracked_posts
ai_settings = generated_tables.ai_settings
ai_providers = generated_tables.ai_providers
ai_accuracy_runs = generated_tables.ai_accuracy_runs
proxy_settings = generated_tables.proxy_settings
platform_accounts = generated_tables.platform_accounts
platform_proxies = generated_tables.platform_proxies
proxy_pools = generated_tables.proxy_pools
proxy_providers = generated_tables.proxy_providers
account_events = generated_tables.account_events
filter_keywords = generated_tables.filter_keywords
crawl_schedules = generated_tables.crawl_schedules
comment_crawl_schedules = generated_tables.comment_crawl_schedules
cleanup_settings = generated_tables.cleanup_settings
cleanup_run_history = generated_tables.cleanup_run_history
discovery_settings = generated_tables.discovery_settings
omar_api_settings = generated_tables.omar_api_settings
external_api_keys = generated_tables.external_api_keys
post_comment_value = generated_tables.post_comment_value
post_visuals = generated_tables.post_visuals
movie_scenes = generated_tables.movie_scenes
movie_scene_labels = generated_tables.movie_scene_labels
comment_cluster_topics = generated_tables.comment_cluster_topics
comment_cluster_members = generated_tables.comment_cluster_members
config_settings = generated_tables.config_settings
movie_measure_settings = generated_tables.movie_measure_settings
movie_events = generated_tables.movie_events
media_people = generated_tables.media_people
media_faces = generated_tables.media_faces
media_face_rejects = generated_tables.media_face_rejects
media_face_scans = generated_tables.media_face_scans
frame_drives = generated_tables.frame_drives
frame_files = generated_tables.frame_files

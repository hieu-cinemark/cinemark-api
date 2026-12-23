"""Danh mục lỗi API song ngữ của cinemark-api, cùng ý tưởng với packages/contracts/src/lib/errorMessages.ts của Worker cinemark.

Mỗi mã lỗi (`snake_case`, ổn định) có đủ câu tiếng Việt (`vi`) và tiếng Anh (`en`); `{tên}` trong câu được thay bằng giá trị cùng tên
trong `params` của lỗi. Trường `error` trong body HTTP vẫn là câu tiếng Anh do nơi raise truyền vào (client cũ đọc trường này),
còn `error_code` + `message_vi` lấy từ danh mục này.

Thêm lỗi mới: thêm một mục vào ERROR_CATALOG (đủ vi + en, cùng tập placeholder) rồi
`raise NotFoundError("câu tiếng Anh", error_code="mã_lỗi", params={...})`. Test `tests/core/test_error_catalog.py` bắt thiếu ngôn ngữ,
lệch placeholder và chỗ raise không có mã trong danh mục."""

from __future__ import annotations

import re

LOCALES = ("vi", "en")

ERROR_CATALOG: dict[str, dict[str, str]] = {
    # mã chung theo lớp lỗi / trạng thái HTTP
    "conflict": {
        "vi": "Yêu cầu xung đột với dữ liệu hiện có.",
        "en": "The request conflicts with existing data",
    },
    "cookie_refused": {
        "vi": "Cookie không qua kiểm tra: {problems}.",
        "en": "The cookie failed validation: {problems}",
    },
    "internal_error": {
        "vi": "Hệ thống gặp lỗi, vui lòng thử lại sau.",
        "en": "Something went wrong",
    },
    "no_saved_session": {
        "vi": "Tài khoản này chưa có phiên đăng nhập đã lưu để dùng lại, hãy dán cookie từ trình duyệt thật.",
        "en": "This account has no saved login to reuse. Paste cookies from a real browser",
    },
    "not_found": {
        "vi": "Không tìm thấy dữ liệu.",
        "en": "Not found",
    },
    "request_invalid": {
        "vi": "Yêu cầu không hợp lệ.",
        "en": "Invalid request",
    },
    "unauthorized": {
        "vi": "Thiếu hoặc sai khoá API.",
        "en": "Missing or invalid API key",
    },
    "upstream_error": {
        "vi": "Dịch vụ phụ thuộc đang gặp lỗi hoặc không truy cập được.",
        "en": "A dependent service failed or is unreachable",
    },
    "validation_error": {
        "vi": "Dữ liệu gửi lên vi phạm quy tắc nghiệp vụ.",
        "en": "The request violates a business rule",
    },
    # dịch vụ ngoài dùng chung (external_http)
    "external_http_status": {
        "vi": "{source} trả về HTTP {status}.",
        "en": "{source} returned HTTP {status}",
    },
    "external_invalid_response": {
        "vi": "{source} trả về dữ liệu không hợp lệ.",
        "en": "{source} returned an invalid response",
    },
    "external_key_rejected": {
        "vi": "{source} từ chối khoá API.",
        "en": "{source} rejected the API key",
    },
    "external_rate_limited": {
        "vi": "{source} đang giới hạn tốc độ, hãy thử lại sau ít phút.",
        "en": "{source} is rate limiting requests, try again shortly",
    },
    "external_timeout": {
        "vi": "{source} phản hồi quá chậm.",
        "en": "{source} timed out",
    },
    "external_unreachable": {
        "vi": "Không kết nối được tới {source}.",
        "en": "Could not reach {source}",
    },
    # Google
    "google_autocomplete_invalid_json": {
        "vi": "Google Autocomplete trả về JSON không hợp lệ.",
        "en": "Google autocomplete returned invalid JSON",
    },
    "google_blocked": {
        "vi": "Google chặn yêu cầu (HTTP {status}) tại {label}.",
        "en": "Google blocked the request ({status}) at {label}",
    },
    "google_http_status": {
        "vi": "Google trả về HTTP {status} tại {label}.",
        "en": "Google returned HTTP {status} at {label}",
    },
    "google_invalid_json": {
        "vi": "{label} trả về JSON không hợp lệ.",
        "en": "{label} returned invalid JSON",
    },
    "google_news_invalid_rss": {
        "vi": "Google News trả về RSS không hợp lệ.",
        "en": "Google News returned invalid RSS",
    },
    "google_trends_invalid_rss": {
        "vi": "Google Trends trả về RSS không hợp lệ.",
        "en": "Google Trends returned invalid RSS",
    },
    "google_trends_no_widgets": {
        "vi": "Google Trends không trả về widget nào.",
        "en": "Google Trends returned no widgets",
    },
    # SearXNG / SerpApi
    "searxng_timeout": {
        "vi": "SearXNG tìm kiếm quá chậm.",
        "en": "SearXNG search timed out",
    },
    "searxng_unexpected_result": {
        "vi": "SearXNG trả về kết quả không như mong đợi.",
        "en": "SearXNG returned an unexpected result",
    },
    "searxng_unreachable": {
        "vi": "Không gọi được SearXNG.",
        "en": "Could not call SearXNG search",
    },
    "searxng_url_missing": {
        "vi": "Chưa cấu hình SEARXNG_URL.",
        "en": "SEARXNG_URL is not configured",
    },
    "serpapi_invalid_json": {
        "vi": "SerpApi trả về JSON không hợp lệ.",
        "en": "SerpApi returned invalid JSON",
    },
    "serpapi_key_missing": {
        "vi": "Chưa cấu hình SERPAPI_API_KEY.",
        "en": "SERPAPI_API_KEY is not configured",
    },
    "serpapi_no_result": {
        "vi": "SerpApi không trả về kết quả Google News Light thành công.",
        "en": "SerpApi did not return a successful Google News Light result",
    },
    "serpapi_timeout": {
        "vi": "SerpApi Google Search phản hồi quá chậm.",
        "en": "SerpApi Google Search timed out",
    },
    "serpapi_unreachable": {
        "vi": "Không gọi được SerpApi Google Search.",
        "en": "Could not call SerpApi Google Search",
    },
    # Trakt / TMDB / OMDb / Wikidata
    "omdb_daily_limit": {
        "vi": "OMDb đã hết hạn mức yêu cầu trong ngày, hãy thử lại vào ngày mai.",
        "en": "OMDb daily request limit reached, try again tomorrow",
    },
    "omdb_imdb_id_invalid": {
        "vi": "IMDb id phải có dạng tt1234567.",
        "en": "IMDb id must look like tt1234567",
    },
    "omdb_invalid_response": {
        "vi": "OMDb trả về dữ liệu không hợp lệ.",
        "en": "OMDb returned an invalid response",
    },
    "omdb_key_missing": {
        "vi": "Chưa cấu hình khoá API OMDb.",
        "en": "OMDb API key is not configured",
    },
    "omdb_key_rejected": {
        "vi": "OMDb từ chối khoá API.",
        "en": "OMDb rejected the API key",
    },
    "omdb_movie_not_found": {
        "vi": "Không tìm thấy phim trên OMDb.",
        "en": "Movie not found on OMDb",
    },
    "tmdb_id_invalid": {
        "vi": "TMDB id phải là số hoặc IMDb id.",
        "en": "TMDB id must be a number or an IMDb id",
    },
    "tmdb_list_invalid": {
        "vi": "Danh sách TMDB phải là một trong: {lists}.",
        "en": "TMDB list must be one of {lists}",
    },
    "tmdb_token_missing": {
        "vi": "Chưa cấu hình token TMDB.",
        "en": "TMDB token is not configured",
    },
    "tmdb_window_invalid": {
        "vi": "Khoảng thời gian trending của TMDB phải là day hoặc week.",
        "en": "TMDB trending window must be day or week",
    },
    "trakt_id_invalid": {
        "vi": "Trakt id phải là IMDb id, Trakt id hoặc slug.",
        "en": "Trakt id must be an IMDb id, a Trakt id or a slug",
    },
    "trakt_key_missing": {
        "vi": "Chưa cấu hình khoá API Trakt.",
        "en": "Trakt API key is not configured",
    },
    "trakt_movie_not_found": {
        "vi": "Trakt không có phim nào với id này.",
        "en": "Trakt has no movie with this id",
    },
    "wikidata_id_invalid": {
        "vi": "Wikidata id phải có dạng Q123456.",
        "en": "Wikidata id must look like Q123456",
    },
    "wikidata_invalid_response": {
        "vi": "Wikidata trả về dữ liệu không hợp lệ.",
        "en": "Wikidata returned an invalid response",
    },
    "wikidata_movie_not_found": {
        "vi": "Không tìm thấy phim trên Wikidata.",
        "en": "Movie not found on Wikidata",
    },
    "wikidata_query_failed": {
        "vi": "Truy vấn Wikidata quá thời gian hoặc thất bại, hãy thu hẹp khoảng quốc gia/năm.",
        "en": "Wikidata query timed out or failed (narrow the country/year range)",
    },
    "wikidata_query_rejected": {
        "vi": "Wikidata từ chối truy vấn (HTTP {status}).",
        "en": "Wikidata rejected the query (HTTP {status})",
    },
    "wikidata_query_timeout": {
        "vi": "Truy vấn Wikidata phản hồi quá chậm.",
        "en": "Wikidata query timed out",
    },
    "wikidata_rate_limited": {
        "vi": "Wikidata đang giới hạn tốc độ, hãy thử lại sau ít phút.",
        "en": "Wikidata is rate limiting requests, try again shortly",
    },
    "wikidata_search_failed": {
        "vi": "Tìm kiếm trên Wikidata thất bại.",
        "en": "Wikidata search failed",
    },
    "wikidata_search_timeout": {
        "vi": "Tìm kiếm trên Wikidata phản hồi quá chậm.",
        "en": "Wikidata search timed out",
    },
    # Omar / từ khoá / hashtag
    "hashtag_invalid": {
        "vi": "Hashtag không hợp lệ.",
        "en": "Invalid hashtag",
    },
    "keyword_create_failed": {
        "vi": "Không tạo được từ khoá (ghi D1 thất bại hoặc không thấy phim).",
        "en": "Could not create keyword (D1 write failed or movie not found)",
    },
    "keyword_empty": {
        "vi": "Từ khoá không được để trống.",
        "en": "keyword must not be empty",
    },
    "keyword_not_found": {
        "vi": "Không có từ khoá {platform} số {keyword_id}.",
        "en": "No {platform} keyword {keyword_id}",
    },
    "enabled_keyword_not_found": {
        "vi": "Không có từ khoá {platform} đang bật số {keyword_id}.",
        "en": "No enabled {platform} keyword {keyword_id}",
    },
    "omar_key_missing": {
        "vi": "Chưa cấu hình khoá API Omar.",
        "en": "Omar API key is not set",
    },
    "omar_keyword_create_failed": {
        "vi": "Không tạo được từ khoá (phim không tồn tại hoặc đã tắt, hoặc D1 lỗi).",
        "en": "Could not create the keyword (movie does not exist or is disabled, or D1 failed)",
    },
    "omar_search_failed": {
        "vi": "Omar tìm hashtag thất bại: {error_type}.",
        "en": "Omar hashtag search failed: {error_type}",
    },
    "omar_search_refused": {
        "vi": "Omar từ chối yêu cầu tìm kiếm: {detail}.",
        "en": "Omar refused the search: {detail}",
    },
    "omar_search_timeout": {
        "vi": "Omar không trả lời yêu cầu tìm hashtag kịp thời gian.",
        "en": "Omar did not answer the hashtag search in time",
    },
    "threads_keyword_hashtag_unsupported": {
        "vi": "Threads không cào theo hashtag, hãy nhập từ khoá dạng chữ thường (ví dụ tên phim).",
        "en": "Threads does not crawl by hashtag - enter a plain-text keyword (e.g. a movie title)",
    },
    "tiktok_hashtag_no_videos": {
        "vi": "Hashtag #{tag} chưa có video nào trên TikTok.",
        "en": "#{tag} has no videos on TikTok",
    },
    "tiktok_hashtag_not_found": {
        "vi": "Không tìm thấy hashtag TikTok đang bật.",
        "en": "Enabled TikTok hashtag not found",
    },
    # AI / RAG
    "ai_answer_failed": {
        "vi": "AI không trả lời được: {detail}.",
        "en": "AI could not answer: {detail}",
    },
    "ai_not_configured": {
        "vi": "Chưa cấu hình nhà cung cấp AI đang hoạt động.",
        "en": "No active AI provider is configured",
    },
    "ai_temporarily_unavailable": {
        "vi": "AI tạm không dùng được, hãy thử lại sau.",
        "en": "AI is temporarily unavailable, please try again later",
    },
    "assistant_question_required": {
        "vi": "Cần nhập câu hỏi cho trợ lý.",
        "en": "A question is required",
    },
    "ai_models_base_url_mismatch": {
        "vi": "Base URL khác với base URL đã lưu của nhà cung cấp - hãy nhập khoá API để dùng URL khác.",
        "en": "The base URL differs from the saved provider's base URL - enter the API key to use a different URL",
    },
    "ai_models_fetch_failed": {
        "vi": "Không lấy được danh sách model từ {url}/models ({error_type}).",
        "en": "Could not fetch the model list from {url}/models ({error_type})",
    },
    "ai_models_key_required": {
        "vi": "Cần có khoá API (hoặc chọn nhà cung cấp đã lưu khoá) để liệt kê model.",
        "en": "An API key is required (or choose a provider with a saved key) to list models",
    },
    "ai_provider_incomplete": {
        "vi": "Nhà cung cấp {provider} còn thiếu base URL / khoá API / model.",
        "en": "Provider {provider} is missing base URL / API key / model",
    },
    "ai_provider_in_use": {
        "vi": "Nhà cung cấp này đang được dùng, hãy chọn nhà cung cấp khác trước khi xoá.",
        "en": "This provider is currently in use - select another provider before deleting it",
    },
    "ai_provider_name_invalid": {
        "vi": "Tên nhà cung cấp chỉ gồm chữ thường, chữ số, dấu gạch ngang và gạch dưới (tối đa 40 ký tự).",
        "en": "Provider name may only contain lowercase letters, digits, hyphens and underscores (max 40 characters)",
    },
    "ai_provider_not_found": {
        "vi": "Không tìm thấy nhà cung cấp {key}.",
        "en": "Provider {key} not found",
    },
    "vector_store_unavailable": {
        "vi": "Kho vector không khả dụng.",
        "en": "Vector store unavailable",
    },
    # tài khoản / proxy / cài đặt
    "account_not_found": {
        "vi": "Không tìm thấy tài khoản {account_id}.",
        "en": "Account {account_id} not found",
    },
    "account_totp_invalid": {
        "vi": "Mã bí mật 2FA của tài khoản {account_id} không hợp lệ.",
        "en": "Account {account_id} has an invalid 2FA secret",
    },
    "account_totp_missing": {
        "vi": "Tài khoản {account_id} chưa cấu hình mã bí mật 2FA.",
        "en": "Account {account_id} has no 2FA secret configured",
    },
    "backoff_range_invalid": {
        "vi": "exhausted_backoff_base_seconds không được lớn hơn exhausted_backoff_max_seconds.",
        "en": "exhausted_backoff_base_seconds must not exceed exhausted_backoff_max_seconds",
    },
    "config_db_unreachable": {
        "vi": "Không kết nối được cơ sở dữ liệu cấu hình (D1).",
        "en": "Could not reach the config database (D1)",
    },
    "cookie_reset_tiktok_only": {
        "vi": "Chỉ đặt lại cookie được cho tài khoản TikTok.",
        "en": "Cookie reset is only supported for tiktok accounts",
    },
    "cooldown_range_invalid": {
        "vi": "cooldown_base_minutes không được lớn hơn cooldown_max_minutes.",
        "en": "cooldown_base_minutes must not exceed cooldown_max_minutes",
    },
    "filter_keyword_duplicate": {
        "vi": "Đã có từ khoá {category} {keyword}.",
        "en": "A {category} keyword {keyword} already exists",
    },
    "filter_keyword_duplicate_pair": {
        "vi": "Đã có từ khoá cùng nhóm và nội dung.",
        "en": "A keyword with that category/text already exists",
    },
    "filter_keyword_not_found": {
        "vi": "Không tìm thấy từ khoá lọc {keyword_id}.",
        "en": "Filter keyword {keyword_id} not found",
    },
    "no_fields_to_update": {
        "vi": "Không có trường nào để cập nhật.",
        "en": "No fields to update",
    },
    "platform_account_not_found": {
        "vi": "Không có tài khoản {platform} số {account_id}.",
        "en": "No {platform} account {account_id}",
    },
    "provider_key_invalid": {
        "vi": "Khoá nhà cung cấp phải gồm 1-64 ký tự a-z, 0-9, _.",
        "en": "provider key must be 1-64 chars of a-z, 0-9, _",
    },
    "proxy_in_use_by_settings": {
        "vi": "Proxy {proxy_id} đang được cài đặt proxy dùng ({keys}). Hãy đổi cài đặt sang proxy khác trước khi xoá.",
        "en": "Proxy {proxy_id} is still referenced by proxy settings ({keys}) - point them elsewhere before deleting",
    },
    "proxy_not_found": {
        "vi": "Không tìm thấy proxy {proxy_id}.",
        "en": "Proxy {proxy_id} not found",
    },
    "proxy_pool_member_not_found": {
        "vi": "Không tìm thấy thành viên pool: tài khoản {account_ids}, proxy {proxy_ids}.",
        "en": "Pool members not found: accounts {account_ids}, proxies {proxy_ids}",
    },
    "proxy_pool_member_platform_mismatch": {
        "vi": "Thành viên không thuộc nền tảng {platform} của pool: tài khoản {account_ids}, proxy {proxy_ids}.",
        "en": "Members are not on platform {platform}: accounts {account_ids}, proxies {proxy_ids}",
    },
    "proxy_pool_name_duplicate": {
        "vi": "Nền tảng {platform} đã có pool tên {name}.",
        "en": "A {platform} pool named {name} already exists",
    },
    "proxy_pool_not_found": {
        "vi": "Không tìm thấy pool {pool_id}.",
        "en": "Pool {pool_id} not found",
    },
    "proxy_pool_platform_mismatch": {
        "vi": "Pool {pool_id} thuộc nền tảng {pool_platform}, không phải {platform}.",
        "en": "Pool {pool_id} is for {pool_platform}, not {platform}",
    },
    "proxy_provider_in_use": {
        "vi": "Nhà cung cấp proxy {key} vẫn đang được {used} dòng proxy dùng.",
        "en": "Provider {key} is still used by {used} proxy row(s)",
    },
    "proxy_provider_not_found": {
        "vi": "Không tìm thấy nhà cung cấp proxy {key}.",
        "en": "Proxy provider {key} not found",
    },
    "proxy_provider_tiktok_synthetic": {
        "vi": "Nhà cung cấp {key} đang là tiktok_synthetic_provider, hãy trỏ sang nơi khác trước.",
        "en": "Provider {key} is the tiktok_synthetic_provider - point it elsewhere first",
    },
    "proxy_settings_public_proxy_invalid": {
        "vi": "Proxy công khai không hợp lệ: {problems}. Chọn proxy nền tảng public đang tồn tại và không dùng chung địa chỉ với proxy facebook/threads.",
        "en": "Invalid public proxy: {problems}. Use an existing public-platform proxy that does not share its address with a facebook/threads proxy",
    },
    "warmup_queue_failed": {
        "vi": "Không xếp được lượt làm nóng phiên vào hàng đợi.",
        "en": "Could not queue session warm-up",
    },
    "warmup_threads_only": {
        "vi": "Làm nóng phiên chỉ hỗ trợ tài khoản Threads.",
        "en": "Session warm-up is only supported for Threads accounts",
    },
    # nhập liệu / thống kê
    "date_range_reversed": {
        "vi": "`from` không được sau `to`.",
        "en": "`from` must not be after `to`",
    },
    "date_range_too_long": {
        "vi": "Khoảng thời gian phải ngắn hơn {max_days} ngày.",
        "en": "Range must be shorter than {max_days} days",
    },
    "import_no_rows": {
        "vi": "Không trích được dòng nào từ nội dung đã dán, hãy kiểm tra mô tả định dạng.",
        "en": "No rows could be extracted from the pasted content - check the format description",
    },
    "import_parse_failed": {
        "vi": "Không đọc được nội dung đã dán ({detail}), hãy mô tả định dạng rõ hơn hoặc dán ít dòng hơn.",
        "en": "Could not parse the pasted content ({detail}) - try describing the format more precisely, or pasting a smaller batch",
    },
    # phim / bài đăng / trang nguồn / tin báo chí
    "comments_facebook_only": {
        "vi": "Chế độ ẩn danh hoặc không giới hạn trang bình luận chỉ áp dụng cho Facebook.",
        "en": "Anonymous access/unlimited comment pages apply only to Facebook",
    },
    "comments_page_limit_required": {
        "vi": "Bình luận có đăng nhập cần số trang giới hạn lớn hơn 0.",
        "en": "Authenticated comments require a positive page limit",
    },
    "facebook_pages_only": {
        "vi": "Chỉ nhận trang Facebook (facebook.com/...).",
        "en": "Only Facebook pages are accepted (facebook.com/...)",
    },
    "movie_delete_failed": {
        "vi": "Không xoá được phim.",
        "en": "Could not remove the movie",
    },
    "movie_not_found": {
        "vi": "Không tìm thấy phim.",
        "en": "Movie not found",
    },
    "movie_save_failed": {
        "vi": "Không lưu được phim.",
        "en": "Could not save the movie",
    },
    "movie_title_empty": {
        "vi": "Tên phim không được để trống.",
        "en": "Title must not be empty",
    },
    "news_already_loading": {
        "vi": "Tin của phim này đang được tải, hãy thử lại sau.",
        "en": "News for this movie is already loading; try again later",
    },
    "news_fetch_failed": {
        "vi": "Lần tải tin trước đó không thành công, hãy thử lại sau.",
        "en": "The previous news fetch did not succeed; try again later",
    },
    "news_not_released": {
        "vi": "Chỉ có tin cho phim đã chiếu và đang được theo dõi.",
        "en": "News is only available for released movies that are being tracked",
    },
    "page_url_invalid": {
        "vi": "URL này không phải trang hoặc hồ sơ.",
        "en": "URL is not a page or profile",
    },
    "page_url_required": {
        "vi": "Cần có URL của trang.",
        "en": "Page URL is required",
    },
    "post_not_found": {
        "vi": "Không tìm thấy bài đăng {post_id}.",
        "en": "No post {post_id}",
    },
    "post_platform_mismatch": {
        "vi": "Bài đăng {post_id} không phải bài {platform}.",
        "en": "Post {post_id} is not a {platform} post",
    },
    "post_url_missing": {
        "vi": "Bài đăng {post_id} chưa có url nên không thể khởi tạo lượt cào bình luận.",
        "en": "Post {post_id} has no stored url - can't bootstrap a comments crawl without one",
    },
    "press_edition_missing": {
        "vi": "Chưa có bản tin báo chí nào để tải thêm.",
        "en": "No press edition available to load more from",
    },
    "press_query_missing": {
        "vi": "Bản tin báo chí hiện tại không lưu câu tìm kiếm nên không tải thêm trang được.",
        "en": "The current press edition has no stored search query, so more pages cannot be loaded",
    },
    "profile_url_id_missing": {
        "vi": "URL profile.php thiếu id.",
        "en": "profile.php URL is missing the id",
    },
    "release_date_invalid": {
        "vi": "Ngày phát hành phải có dạng YYYY-MM-DD.",
        "en": "Release date must be YYYY-MM-DD",
    },
    "source_page_duplicate": {
        "vi": "Trang này đã có trong danh sách.",
        "en": "This page is already in the list",
    },
    "source_page_not_found": {
        "vi": "Không tìm thấy trang nguồn.",
        "en": "Source page not found",
    },
    "source_page_not_found_after_insert": {
        "vi": "Không tìm thấy trang nguồn {source_id} sau khi thêm.",
        "en": "Source page {source_id} not found after insert",
    },
    "threads_channel_url_invalid": {
        "vi": "URL kênh Threads phải có dạng threads.com/@ten_kenh.",
        "en": "Threads channel URL must look like threads.com/@channel_name",
    },
}

_PLACEHOLDER = re.compile(r"\{([a-z_]+)\}")


def placeholders(text: str) -> set[str]:
    """Tập tên placeholder `{tên}` có trong một câu của danh mục.

    Args:
        text: Văn bản đầu vào.
    """

    return set(_PLACEHOLDER.findall(text))


def pick_locale(accept_language: str | None) -> str:
    """Chọn ngôn ngữ được hỗ trợ đầu tiên trong Accept-Language.

    Args:
        accept_language: Danh sách ngôn ngữ do client gửi, có thể kèm vùng và trọng số.

    Returns:
        Mã ngôn ngữ được hỗ trợ hoặc `vi` nếu không tìm thấy.
    """

    for entry in (accept_language or "").split(","):
        locale = entry.split(";", 1)[0].strip().lower().split("-", 1)[0]
        if locale in LOCALES:
            return locale

    return "vi"


def translate_error(code: str, params: dict[str, object] | None = None, locale: str = "vi") -> str | None:
    """Câu của mã lỗi theo ngôn ngữ, đã thay `{tên}` bằng giá trị trong params. Trả None khi mã không có trong danh mục."""
    entry = ERROR_CATALOG.get(code)

    if entry is None:
        return None
    text = entry.get(locale)

    if text is None:
        return None

    if params:
        for name, value in params.items():
            text = text.replace("{" + name + "}", str(value))

    return text

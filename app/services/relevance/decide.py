"""Quyết định độ liên quan CUỐI CÙNG của một bài với một phim - MỘT hàm công khai duy nhất (`final_relevance`) cho ingest
consumer, job gán lại nhãn (scripts/jobs/relabel_post_relevance.py) và CLI scripts/tools/relabel.py, để bài cũ và bài mới
luôn ra cùng một nhãn. Cả lệnh nâng bài `uncertain` của CLI (promote_decision) cũng chỉ là lớp bọc mỏng quanh hàm này.

Thứ tự luật: mention_check -> before_campaign -> hashtag_only/no_mention -> (rules-only: youtube_noise -> strict_no_context ->
manual_rules; chế độ thường: resolve_relevance, đã gồm youtube_noise) -> common_phrase."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from app.core.config import settings
from app.services.relevance.relevance_rules import (
    BEFORE_CAMPAIGN_REASON,
    MULTI_HASHTAG_REASON,
    STRONG_MENTION_KEEPS,
    before_campaign_reason,
    common_phrase_reason,
    has_film_context,
    mention_check,
    resolve_relevance,
    youtube_noise_reason,
)

# Lý do ngữ cảnh khi bài YouTube bị lọc là rác trong chế độ rules-only.
YOUTUBE_NOISE_REASON = "youtube_noise"


def final_relevance(
    draft: dict[str, Any],
    movie: dict[str, Any],
    relevance_label: str | None,
    relevance_confidence: float | None,
    *,
    platform: str | None,
    strict: bool,
    has_keyword: bool,
    keyword_text: str | None = None,
    other_titles: Iterable[str | None] = (),
    author_affinity: bool = False,
) -> tuple[bool | None, str | None, str | None]:
    """Quyết định (ai_relevant, nhãn, lý do ngữ cảnh) cuối cùng cho bài sẽ được lưu. AI "uncertain" / không kết luận / phim
    "chặt": xem relevance_rules.resolve_relevance. Hai luật ẩn áp cho cả chế độ rules-only lẫn thường, chạy trước mọi luật
    khác: bài đăng quá sớm so với ngày chiếu (before_campaign -> not_related) và bài chỉ gắn phim bằng hashtag
    (hashtag_only -> uncertain). `other_titles`: tên các phim đang theo dõi khác - phần tên dùng chung trong loạt phim
    không tính là nhắc phim này (xem mention_check). `author_affinity`: tác giả hay nhắc phim (chỉ script tính được, ingest
    để mặc định False). Thứ tự: mention_check -> before_campaign -> resolve_relevance -> common_phrase (rules-only chèn thêm youtube_noise trước khi nhận)."""

    weak_reason, kept_by = mention_check(
        draft.get("content"),
        movie,
        [keyword_text, *movie.get("keywords", [])],
        draft.get("posted_at"),
        author_affinity,
        other_titles,
    )

    # Bài nhắc rõ phim (tên phim / hashtag riêng của phim) thì đăng sớm cũng giữ: casting, công bố dự án trước cả năm.
    strong_mention = kept_by in STRONG_MENTION_KEEPS

    if not strong_mention and before_campaign_reason(draft.get("posted_at"), movie):
        return False, "not_related", BEFORE_CAMPAIGN_REASON

    if weak_reason:
        return False, "uncertain", weak_reason

    # Đủ mọi hashtag của từ khoá nhiều hashtag là tín hiệu mạnh: nhận luôn, không cần AI / ngữ cảnh phim.
    if kept_by == MULTI_HASHTAG_REASON and not youtube_noise_reason(draft.get("content"), platform):
        return True, "related", MULTI_HASHTAG_REASON

    if settings.relevance_rules_only:
        # Video YouTube rác (phim bộ/nhạc/truyện/văn nghệ): cùng kết quả với nhánh noise của resolve_relevance - lưu ẩn.
        if youtube_noise_reason(draft.get("content"), platform):
            return False, "uncertain", YOUTUBE_NOISE_REASON

        # Đã qua cổng tên phim/viết tắt/từ khoá ở trên - chế độ thủ công coi vậy là liên quan.
        # Phim "chặt" (kể cả chỉ trên YouTube): đủ tên phim chưa đủ, phải có tín hiệu gắn đúng phim - không có thì lưu ẩn.
        strict_without_context = strict and not has_film_context(draft.get("content"), movie)

        if strict_without_context:
            ai_relevant, relevance_label, context = False, "uncertain", "strict_no_context"
        else:
            ai_relevant, relevance_label, context = True, "related", "manual_rules"
    else:
        ai_relevant, relevance_label, context = resolve_relevance(
            relevance_label,
            draft.get("content"),
            movie,
            has_keyword=has_keyword,
            strict=strict,
            confidence=relevance_confidence,
            full_title_rule=movie.get("slug") not in settings.ambiguous_title_movies,
            posted_at=draft.get("posted_at"),
            platform=platform,
        )

    # Tên phim là cụm từ thông dụng (settings.common_phrase_movie_slugs): bài chỉ chứa cụm từ theo nghĩa thường thì lưu ẩn.
    is_common_phrase_movie = movie.get("slug") in settings.common_phrase_movies

    if (
        ai_relevant
        and is_common_phrase_movie
        and not common_phrase_reason(draft.get("content"), movie, settings.common_phrase_terms_for(movie.get("slug")))
    ):
        ai_relevant, relevance_label, context = False, "uncertain", "common_phrase_no_context"

    return ai_relevant, relevance_label, context

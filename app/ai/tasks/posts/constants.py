"""Hằng số và kiểu dữ liệu dùng chung cho các tác vụ AI phân loại bài viết (`app/ai/tasks/posts/`)."""

from __future__ import annotations

from typing import Any

TASK = "post_relevance"
MAX_CONTENT_CHARS = 1500
BATCH_SIZE = 10
BATCH_WINDOW_S = 1.5
# Số lô chờ AI cùng lúc: provider chạy 2 lô song song, lô thứ ba để sẵn.
MAX_BATCHES_IN_FLIGHT = 3
RELEVANCE_LABELS = {"relevant": "related", "irrelevant": "not_related", "uncertain": "uncertain"}

Verdict = dict[str, Any]

"""Ghim cách các bộ đọc JSON từ câu trả lời của AI xử lý từng dạng đầu vào.

Có 3 bộ đọc từng tách riêng: `parse_json_response` (bỏ khối code rồi json.loads), `_first_json_object` của report (thêm lấy
giá trị đầu khi dư dữ liệu) và các hàm tìm `{...}` bằng regex trong scripts (name_scenes, summarize_clusters). Giờ chỉ còn
`parse_json_response`, mức rộng nhất của cả ba; các test dưới đây là bản ghim lúc chưa gộp, đã đổi chỗ nào lenient hơn.
"""

from __future__ import annotations

import json

import pytest

from app.ai.providers.client import parse_json_response
from scripts.clusters import name_scenes, summarize_clusters

PLAIN = '{"a": 1}'
FENCED = '```json\n{"a": 1}\n```'
FENCED_NO_LANG = '```\n{"a": 1}\n```'
PADDED = '  \n{"a": 1}\n  '
LIST_REPLY = '[{"a": 1}, {"a": 2}]'
PROSE_BEFORE = 'Đây là kết quả:\n{"a": 1}'
PROSE_AFTER = '{"a": 1}\nHy vọng giúp được bạn.'
PROSE_AROUND = 'Kết quả: {"a": 1} xong.'
TWO_OBJECTS = '{"a": 1}\n{"b": 2}'
TRUNCATED = '{"a": [{"b'
EMPTY = ""


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (PLAIN, {"a": 1}),
        (FENCED, {"a": 1}),
        (FENCED_NO_LANG, {"a": 1}),
        (PADDED, {"a": 1}),
        (LIST_REPLY, [{"a": 1}, {"a": 2}]),
    ],
)
def test_parse_json_response_accepts_clean_and_fenced(text, expected):
    assert parse_json_response(text) == expected


@pytest.mark.parametrize("text", [TRUNCATED, EMPTY])
def test_parse_json_response_rejects_broken_input(text):
    with pytest.raises(json.JSONDecodeError):
        parse_json_response(text)


@pytest.mark.parametrize(
    ("text", "expected"),
    [(TWO_OBJECTS, {"a": 1}), (PROSE_AFTER, {"a": 1}), (PROSE_BEFORE, {"a": 1}), (PROSE_AROUND, {"a": 1})],
)
def test_parse_json_response_takes_the_first_value_when_there_is_extra_text(text, expected):
    assert parse_json_response(text) == expected


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (PLAIN, {"a": 1}),
        (FENCED, {"a": 1}),
        (PROSE_BEFORE, {"a": 1}),
        (PROSE_AROUND, {"a": 1}),
        (TWO_OBJECTS, {"a": 1}),  # trước khi gộp bộ đọc: None (regex {.*} nuốt cả hai object)
    ],
)
def test_scene_reply_finds_the_object_inside_prose(text, expected):
    assert name_scenes.parse_scene_reply(text) == expected


@pytest.mark.parametrize("text", [TRUNCATED, EMPTY, "không có JSON", LIST_REPLY])
def test_scene_reply_returns_none_when_unreadable(text):
    assert name_scenes.parse_scene_reply(text) is None


def test_parse_summary_keeps_only_the_summary_keys():
    text = 'Kết quả:\n```json\n{"tom_tat": "Hay", "khen": ["a"], "che": [], "trich_dan": ["x"], "extra": 1}\n```'
    assert summarize_clusters.parse_summary(text) == {"tom_tat": "Hay", "khen": ["a"], "che": [], "trich_dan": ["x"]}


def test_parse_summary_fills_missing_keys_with_none():
    assert summarize_clusters.parse_summary('{"tom_tat": "Hay"}') == {
        "tom_tat": "Hay",
        "khen": None,
        "che": None,
        "trich_dan": None,
    }


@pytest.mark.parametrize("text", [None, "", "không có JSON", '{"tom_tat": "cụt'])
def test_parse_summary_returns_none_when_unreadable(text):
    assert summarize_clusters.parse_summary(text) is None

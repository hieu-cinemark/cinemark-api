"""handle_post: bài chỉ gắn phim bằng hashtag bị ẩn, bài nhắc tên phim trong chữ thì giữ - cả chế độ rules-only lẫn thường."""

import pytest

from tests.workers.ingest_consumer.test_pin_handle_post import MOVIES, TITLE, _payload, _run

# #qat là hashtag chung chung của phim (từ khoá ngắn): không phải hashtag đặc trưng như #quyantang (tên phim).
HASHTAG_ONLY_TEXT = "Dữ dữ lắm nha mọi người ơi #qat #fyp"

PLAIN_TEXT = f"Hôm qua mình xem {TITLE} thấy hay lắm #quyantang"

MODES = [
    pytest.param({"relevance_rules_only": True}, id="rules_only"),
    pytest.param({"relevance_rules_only": False}, id="normal"),
]


def _persisted(events):
    """Các lời gọi persist_post trong vết sự kiện."""

    return [event[1] for event in events if event[0] == "persist_post"]


def _decisions(events):
    """Các lời gọi _decide trong vết sự kiện."""

    return [event[1] for event in events if event[0] == "decide"]


def _draft(content, posted_at=None):
    return {"external_id": "e1", "content": content, "posted_at": posted_at}


@pytest.mark.parametrize("flags", MODES)
def test_hashtag_only_post_is_hidden(flags, monkeypatch):
    monkeypatch.setitem(MOVIES["m1"], "keywords", [TITLE, "#qat"])
    events = _run(_payload(), draft=_draft(HASHTAG_ONLY_TEXT), flags=flags, routes=[None], monkeypatch=monkeypatch)
    persisted = _persisted(events)

    assert len(persisted) == 1
    assert persisted[0]["ai_relevant"] is False
    assert persisted[0]["relevance_label"] == "uncertain"
    assert _decisions(events)[0]["reason"] == "hashtag_only"


@pytest.mark.parametrize("flags", MODES)
def test_plain_mention_post_is_kept(flags, monkeypatch):
    events = _run(_payload(), draft=_draft(PLAIN_TEXT), flags=flags, monkeypatch=monkeypatch)
    persisted = _persisted(events)

    assert len(persisted) == 1
    assert persisted[0]["ai_relevant"] is True
    assert _decisions(events)[0]["reason"] != "hashtag_only"


@pytest.mark.parametrize("flags", MODES)
def test_before_campaign_weak_post_is_not_related(flags, monkeypatch):
    """Bài đăng quá sớm và chỉ gắn phim bằng hashtag chung: not_related (before_campaign)."""
    monkeypatch.setitem(MOVIES["m1"], "released_at", "2026-11-27")
    monkeypatch.setitem(MOVIES["m1"], "keywords", [TITLE, "#qat"])
    events = _run(
        _payload(),
        draft=_draft(HASHTAG_ONLY_TEXT, "2024-05-01T00:00:00"),
        flags=flags,
        routes=[None],
        monkeypatch=monkeypatch,
    )
    persisted = _persisted(events)

    assert len(persisted) == 1
    assert persisted[0]["ai_relevant"] is False
    assert persisted[0]["relevance_label"] == "not_related"
    assert _decisions(events)[0]["reason"] == "before_campaign"


@pytest.mark.parametrize("flags", MODES)
def test_before_campaign_post_naming_film_is_kept(flags, monkeypatch):
    """Bài đăng quá sớm nhưng phần chữ nhắc rõ tên phim (casting, công bố dự án): vẫn giữ."""
    monkeypatch.setitem(MOVIES["m1"], "released_at", "2026-11-27")
    events = _run(
        _payload(), draft=_draft(PLAIN_TEXT, "2024-05-01T00:00:00"), flags=flags, routes=[None], monkeypatch=monkeypatch
    )
    persisted = _persisted(events)

    assert len(persisted) == 1
    assert persisted[0]["relevance_label"] != "not_related"
    assert _decisions(events)[0]["reason"] != "before_campaign"


@pytest.mark.parametrize("flags", MODES)
def test_hashtag_only_hidden_post_is_rerouted_first(flags, monkeypatch):
    monkeypatch.setitem(MOVIES["m1"], "keywords", [TITLE, "#qat"])
    events = _run(_payload(), draft=_draft(HASHTAG_ONLY_TEXT), flags=flags, routes=["kw2"], monkeypatch=monkeypatch)

    assert any(event[0] == "route" for event in events)


def test_tracked_source_post_skips_rule(monkeypatch):
    events = _run(_payload(source="tracked"), draft=_draft(HASHTAG_ONLY_TEXT), monkeypatch=monkeypatch)
    persisted = _persisted(events)

    assert persisted[0]["relevance_label"] == "related"


@pytest.mark.parametrize("flags", MODES)
def test_film_specific_hashtag_post_is_kept(flags, monkeypatch):
    events = _run(_payload(), draft=_draft("Dữ dữ lắm nha #quyantang #fyp"), flags=flags, monkeypatch=monkeypatch)

    assert _persisted(events)[0]["ai_relevant"] is True

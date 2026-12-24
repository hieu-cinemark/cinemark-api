"""settings.comment_ai_enabled=False: bình luận chỉ qua luật -> cache -> ViSoBERT (mọi độ tự tin), không gọi AI."""

import asyncio

from app.ai.tasks.comments import sentiment
from app.core.config import settings


def _setup(monkeypatch, predictions):
    monkeypatch.setattr(settings, "comment_ai_enabled", False)

    async def no_cache(messages):
        return [None] * len(messages)

    async def predict(texts, kind="post"):
        return predictions(texts)

    async def ai_called(*args, **kwargs):
        raise AssertionError("AI không được gọi cho bình luận")

    monkeypatch.setattr(sentiment, "cached_comment_labels", no_cache)
    monkeypatch.setattr(sentiment.visobert, "predict", predict)
    monkeypatch.setattr(sentiment, "_classify_batch", ai_called)


def test_low_confidence_comments_still_labelled_by_visobert(monkeypatch):
    _setup(monkeypatch, lambda texts: [("negative", 0.41)] * len(texts))
    labels = asyncio.run(sentiment.classify_comments(["kịch bản hơi rối, xem không hiểu lắm"]))
    assert labels == [{"sentiment": "negative", "aspects": [], "stage": "khac", "source": "visobert"}]


def test_model_unavailable_leaves_comments_unlabelled_without_ai(monkeypatch):
    _setup(monkeypatch, lambda texts: None)
    assert asyncio.run(sentiment.classify_comments(["phim này hay thật sự, xem hai lần"])) == [None]


def test_cinema_topic_is_added_in_local_only_mode_without_calling_ai(monkeypatch):
    _setup(monkeypatch, lambda texts: [("neutral", 0.6)] * len(texts))
    labels = asyncio.run(sentiment.classify_comments(["Ai đi xem phim ở rạp tối nay không?"]))
    assert labels == [{"sentiment": "neutral", "aspects": ["di_rap:0"], "stage": "khac", "source": "visobert"}]


def test_visobert_disabled_leaves_model_comments_null_for_cinesense_but_keeps_rule_labels(monkeypatch):
    # VISOBERT_ENABLED=false (chuyển sang CineSense): ingest không nạp model, câu cần model để NULL, câu luật vẫn có nhãn.
    monkeypatch.setattr(settings, "comment_ai_enabled", False)
    monkeypatch.setattr(settings, "visobert_enabled", False)

    async def no_cache(messages):
        return [None] * len(messages)

    monkeypatch.setattr(sentiment, "cached_comment_labels", no_cache)
    labels = asyncio.run(sentiment.classify_comments(["phim này hay thật sự, xem hai lần", "@Nguyễn Văn An"]))
    assert labels[0] is None
    assert labels[1] is not None
    assert labels[1]["source"] == "rule"


def test_cinesense_enabled_posts_skip_visobert_and_ai(monkeypatch):
    # CINESENSE_ENABLED=true: kể cả bài đăng khi AI bật cũng không gọi ViSoBERT / AI, để NULL cho timer CineSense.
    _setup(monkeypatch, lambda texts: [("positive", 0.99)] * len(texts))
    monkeypatch.setattr(settings, "cinesense_enabled", True)
    monkeypatch.setattr(settings, "comment_ai_enabled", True)

    async def ai_on():
        return True

    monkeypatch.setattr(sentiment, "ai_is_enabled", ai_on)
    labels = asyncio.run(
        sentiment.classify_comments(["Phim này quá đỉnh, ai chưa xem thì đi xem ngay đi"], kind="post")
    )
    assert labels == [None]

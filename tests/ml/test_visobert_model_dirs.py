"""Chọn thư mục model ViSoBERT cho bình luận / bài đăng và giai đoạn (không nạp model thật)."""

from __future__ import annotations

import asyncio
from pathlib import Path

from app.ai.tasks.comments import sentiment
from app.core.config import settings
from app.ml import visobert
from scripts.jobs import stage_label


def test_comment_dir_falls_back_to_post_dir(monkeypatch):
    monkeypatch.setattr(settings, "visobert_model_dir", "models/post-a")
    monkeypatch.setattr(settings, "visobert_comment_model_dir", "")

    assert visobert.model_dir_for("comment") == visobert.model_dir_for("post")
    assert visobert.model_dir_for("comment").name == "post-a"


def test_comment_dir_overrides_when_set(monkeypatch):
    monkeypatch.setattr(settings, "visobert_model_dir", "models/post-a")
    monkeypatch.setattr(settings, "visobert_comment_model_dir", "models/comment-b")

    assert visobert.model_dir_for("comment").name == "comment-b"
    assert visobert.model_dir_for("post").name == "post-a"


def test_absolute_dir_kept(monkeypatch):
    monkeypatch.setattr(settings, "visobert_comment_model_dir", "/opt/x/comment-c")

    assert visobert.model_dir_for("comment") == Path("/opt/x/comment-c")


def test_one_classifier_per_dir(monkeypatch, tmp_path):
    loaded: list[Path] = []

    class FakeClassifier:
        device = "cpu"

        def __init__(self, model_dir: Path) -> None:
            loaded.append(model_dir)

    for name in ("post-a", "comment-b"):
        (tmp_path / name).mkdir()
        (tmp_path / name / "model.safetensors").write_text("x")

    monkeypatch.setattr(settings, "visobert_enabled", True)
    monkeypatch.setattr(settings, "visobert_model_dir", str(tmp_path / "post-a"))
    monkeypatch.setattr(settings, "visobert_comment_model_dir", str(tmp_path / "comment-b"))
    monkeypatch.setattr(visobert, "_Classifier", FakeClassifier)
    monkeypatch.setattr(visobert, "_models", {})
    monkeypatch.setattr(visobert, "_failed", set())

    post_model = visobert._get("post")
    comment_model = visobert._get("comment")

    assert post_model is not comment_model
    assert visobert._get("post") is post_model
    assert visobert._get("comment") is comment_model
    assert loaded == [tmp_path / "post-a", tmp_path / "comment-b"]


def test_missing_dir_is_remembered_as_failed(monkeypatch, tmp_path):
    monkeypatch.setattr(settings, "visobert_enabled", True)
    monkeypatch.setattr(settings, "visobert_comment_model_dir", str(tmp_path / "missing"))
    monkeypatch.setattr(visobert, "_models", {})
    monkeypatch.setattr(visobert, "_failed", set())

    assert visobert._get("comment") is None
    assert tmp_path / "missing" in visobert._failed


def test_sentiment_task_picks_model_kind(monkeypatch):
    kinds: list[str] = []

    async def fake_predict(texts, kind="post"):
        kinds.append(kind)

        return [("positive", 0.99)] * len(texts)

    async def no_cache(messages):
        return [None] * len(messages)

    async def remember(_):
        return None

    async def enabled():
        return True

    monkeypatch.setattr(visobert, "predict", fake_predict)
    monkeypatch.setattr(sentiment, "cached_comment_labels", no_cache)
    monkeypatch.setattr(sentiment, "remember_comment_labels", remember)
    monkeypatch.setattr(sentiment, "ai_is_enabled", enabled)

    asyncio.run(sentiment.classify_comments(["Phim hay quá trời luôn mọi người ơi"]))
    asyncio.run(sentiment.classify_comments(["Phim hay quá trời luôn mọi người ơi"], kind="post"))

    assert kinds == ["comment", "post"]


def test_stage_model_dir_from_settings(monkeypatch):
    monkeypatch.setattr(settings, "stage_model_dir", "models/stage-v2")

    assert stage_label.stage_model_dir() == stage_label.ROOT / "models" / "stage-v2"

    monkeypatch.setattr(settings, "stage_model_dir", "/opt/stage-v3")

    assert stage_label.stage_model_dir() == Path("/opt/stage-v3")

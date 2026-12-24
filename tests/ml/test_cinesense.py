"""Test app/ml/cinesense.py: ghép 2 đoạn đầu vào giống bản tham chiếu (cinesense_infer.py), nạp trọng số fp16 -> fp32, dự đoán theo lô
giữ đúng thứ tự. Không nạp model 1GB - model thử là encoder XLM-R nhỏ sinh tại chỗ."""

import json
from pathlib import Path
from typing import Any

import pytest

from app.core.config import settings
from app.ml import cinesense


class _RecordingTokenizer:
    """Tokenizer giả: ghi lại các đối số gọi để kiểm cách mã hoá cặp đoạn."""

    def __init__(self) -> None:
        self.calls: list[tuple[list[str], list[str], dict[str, Any]]] = []

    def __call__(self, firsts: list[str], seconds: list[str], **kwargs: Any) -> str:
        self.calls.append((firsts, seconds, kwargs))
        return "encoded"


def test_post_segments_have_no_context():
    first, second = cinesense.build_segments("post", "Mai", "  Phim  hay\nquá ", "bỏ qua ngữ cảnh")
    assert first == "[POST] Mai"
    assert second == "Phim hay quá"


def test_comment_segments_append_context_cut_to_150():
    context = "bài gốc " * 40
    first, second = cinesense.build_segments("comment", "Mai", "hay lắm", context)
    assert first == "[COMMENT] Mai"
    assert second.startswith("hay lắm || bài gốc bài gốc")
    expected_context = " ".join(context.split())[:150]
    assert second == "hay lắm || " + expected_context


def test_segments_without_film_or_context():
    assert cinesense.build_segments("comment", "", "ok", "") == ("[COMMENT]", "ok")
    assert cinesense.build_segments("comment", None, "ok", "   ") == ("[COMMENT]", "ok")


def test_text_is_cut_to_500_chars():
    _, second = cinesense.build_segments("comment", "", "a" * 800, "")
    assert len(second) == 500


def test_encode_pairs_segments_and_truncates_only_second():
    tokenizer = _RecordingTokenizer()
    rows = [
        {"type": "comment", "film": "Mai", "text": "hay", "context": "bài gốc"},
        {"type": "post", "film": "", "text": "trailer", "context": "bỏ"},
    ]
    assert cinesense.encode(tokenizer, rows) == "encoded"
    firsts, seconds, kwargs = tokenizer.calls[0]
    assert firsts == ["[COMMENT] Mai", "[POST]"]
    assert seconds == ["hay || bài gốc", "trailer"]
    assert kwargs["truncation"] == "only_second"
    assert kwargs["max_length"] == 160
    assert kwargs["padding"] is True
    assert kwargs["return_tensors"] == "pt"


def test_model_dir_relative_and_absolute(monkeypatch, tmp_path):
    monkeypatch.setattr(settings, "cinesense_model_dir", "models/cinesense-v2")
    assert cinesense.model_dir() == cinesense.ROOT / "models" / "cinesense-v2"
    monkeypatch.setattr(settings, "cinesense_model_dir", str(tmp_path))
    assert cinesense.model_dir() == tmp_path


def _write_tiny_model(directory: Path) -> None:
    """Thư mục model thu nhỏ đúng định dạng export_cinesense: trọng số fp16, tokenizer.json, cinesense_config.json, encoder_config/."""
    import torch
    from tokenizers import Tokenizer, models, pre_tokenizers
    from transformers import AutoModel, XLMRobertaConfig

    vocab = {"<s>": 0, "<pad>": 1, "</s>": 2, "<unk>": 3, "[POST]": 4, "[COMMENT]": 5, "hay": 6, "dở": 7, "||": 8}
    tokenizer = Tokenizer(models.WordLevel(vocab, unk_token="<unk>"))
    tokenizer.pre_tokenizer = pre_tokenizers.WhitespaceSplit()
    directory.mkdir(parents=True)
    tokenizer.save(str(directory / "tokenizer.json"))
    (directory / "tokenizer_config.json").write_text(
        json.dumps(
            {
                "tokenizer_class": "PreTrainedTokenizerFast",
                "bos_token": "<s>",
                "eos_token": "</s>",
                "pad_token": "<pad>",
                "unk_token": "<unk>",
                "sep_token": "</s>",
                "cls_token": "<s>",
            }
        )
    )
    config = XLMRobertaConfig(
        vocab_size=len(vocab),
        hidden_size=16,
        num_hidden_layers=1,
        num_attention_heads=2,
        intermediate_size=32,
        max_position_embeddings=64,
        pad_token_id=1,
    )
    config.save_pretrained(str(directory / "encoder_config"))
    heads = {
        name: {"id2label": {str(i): label for i, label in enumerate(labels)}}
        for name, labels in cinesense.HEADS.items()
    }
    (directory / "cinesense_config.json").write_text(
        json.dumps({"architecture": "CineSenseModel", "max_len": 32, "heads": heads})
    )
    torch.manual_seed(0)
    encoder = AutoModel.from_config(config, add_pooling_layer=False)
    model = cinesense._model_class(torch)(encoder)
    state = {}
    for key, value in model.state_dict().items():
        state[key] = value.half() if value.is_floating_point() else value
    torch.save(state, directory / "model.pt")


def test_load_upcasts_fp16_and_predicts_in_input_order(tmp_path):
    pytest.importorskip("torch")
    pytest.importorskip("transformers")
    directory = tmp_path / "tiny"
    _write_tiny_model(directory)
    cinesense._cache.clear()

    model = cinesense.load(directory, batch_size=2)
    assert cinesense.load(directory) is model  # cache theo thư mục
    assert next(model.model.parameters()).dtype.is_floating_point
    assert str(next(model.model.parameters()).dtype) == "torch.float32"

    rows = [
        {"type": "comment", "film": "", "text": "hay hay hay", "context": "dở"},
        {"type": "post", "film": "", "text": "dở", "context": ""},
        {"type": "comment", "film": "", "text": "hay", "context": ""},
    ]
    results = model.predict_batch(rows)
    assert len(results) == 3
    for result in results:
        assert list(result["sent"]) == ["pos", "neu", "neg", "irr"]
        assert list(result["stage"]) == ["hong", "da_xem", "khac"]
        assert list(result["neg"]) == ["none", "phim", "nguoi", "cai_nhau", "rap"]
        for probs in result.values():
            assert abs(sum(probs.values()) - 1.0) < 1e-4

    # Thứ tự trả về theo đầu vào, không theo thứ tự sắp độ dài nội bộ: dự đoán từng dòng riêng phải trùng.
    alone = model.predict_batch([rows[0]])[0]
    assert alone["sent"] == pytest.approx(results[0]["sent"], abs=1e-4)
    cinesense._cache.clear()

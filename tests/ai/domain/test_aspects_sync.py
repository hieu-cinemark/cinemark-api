"""Nhãn khía cạnh Python phải khớp nguồn TypeScript (cinemark packages/contracts/src/lib/aspects.ts).

aspects_snapshot.json được sinh từ bản TS: trong repo cinemark chạy
    node scripts/export-aspects-snapshot.mjs <cinemark-api>/app/ai/domain/aspects_snapshot.json
Sửa nhãn/key ở TS -> sinh lại snapshot -> sửa aspects.py cho khớp; test này fail khi hai bên lệch.
"""

import json
from pathlib import Path

from app.ai.domain import aspects

SNAPSHOT = json.loads((Path(aspects.__file__).parent / "aspects_snapshot.json").read_text(encoding="utf-8"))


def _vi(scope: str) -> dict[str, str]:
    return {item["key"]: item["vi"] for item in SNAPSHOT if scope in item["scope"]}


def test_comment_aspects_match_snapshot():
    assert {key: label for key, (label, _desc) in aspects.ASPECTS.items()} == _vi("comment")
    assert list(aspects.ASPECTS) == [item["key"] for item in SNAPSHOT if "comment" in item["scope"]]


def test_review_aspects_match_snapshot():
    assert aspects.REVIEW_ASPECTS == _vi("review")
    assert len(aspects.REVIEW_ASPECTS) == 14


def test_every_aspect_has_prompt_description():
    for _label, desc in [*aspects.ASPECTS.values(), *aspects.REVIEW_ONLY_ASPECTS.values()]:
        assert desc.strip()

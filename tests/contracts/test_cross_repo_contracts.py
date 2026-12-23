"""Kiểm tra đồng bộ hằng số dùng chung giữa `cinemark-api` (`app/core/constants.py`, `app/core/time.py`) và
`cinemark/packages/contracts/src/` khi hai repo nằm cạnh nhau trong workspace.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from app.core.constants import ALL_PLATFORMS, AUTHOR_TIERS, SPONTANEOUS_TIERS, TIER_ALIASES
from app.core.time import DAY_MS, DAY_SECONDS
from tests.support.paths import WORKSPACE_ROOT

CONTRACTS_SRC = WORKSPACE_ROOT / "cinemark" / "packages" / "contracts" / "src"


def _contracts_dir() -> Path:
    if not CONTRACTS_SRC.is_dir():
        pytest.skip(f"Không có repo sibling contracts tại {CONTRACTS_SRC}")
    return CONTRACTS_SRC


def _extract_ts_strings(source: str, symbol: str) -> list[str]:
    match = re.search(rf"export const {symbol}\b[^=]*=\s*(?:new Set\s*\()?\s*\[([^\]]+)\]", source, re.DOTALL)
    assert match, f"Không tìm thấy mảng {symbol} trong contracts"
    return re.findall(r"'([^']+)'", match.group(1))


def test_platforms_match_contracts() -> None:
    text = (_contracts_dir() / "lib" / "constants.ts").read_text(encoding="utf-8")
    match = re.search(r"export const PLATFORM\s*=\s*\{([^}]+)\}", text, re.DOTALL)
    assert match, "Không tìm thấy đối tượng PLATFORM trong contracts"
    ts_platforms = re.findall(r"'([^']+)'", match.group(1))
    assert set(ts_platforms) == set(ALL_PLATFORMS)


def test_author_tiers_match_contracts() -> None:
    text = (_contracts_dir() / "lib" / "social" / "authorTiers.ts").read_text(encoding="utf-8")
    classifiable = set(_extract_ts_strings(text, "CLASSIFIABLE_AUTHOR_TIERS"))
    assert set(AUTHOR_TIERS) <= classifiable
    assert classifiable == set(AUTHOR_TIERS) | {"fan", "talent"}
    assert set(TIER_ALIASES.keys()) <= classifiable
    assert set(TIER_ALIASES.values()) <= set(AUTHOR_TIERS)
    assert set(_extract_ts_strings(text, "SPONTANEOUS_AUTHOR_TIERS")) == set(SPONTANEOUS_TIERS)


def test_time_constants_match_contracts() -> None:
    text = (_contracts_dir() / "lib" / "time" / "timeConstants.ts").read_text(encoding="utf-8")
    sec_match = re.search(r"export const DAY_SECONDS\s*=\s*([\d_]+)\s*;", text)
    ms_match = re.search(r"export const DAY_MS\s*=\s*([\d_]+)\s*;", text)
    assert sec_match and ms_match
    assert int(sec_match.group(1).replace("_", "")) == DAY_SECONDS
    assert int(ms_match.group(1).replace("_", "")) == DAY_MS

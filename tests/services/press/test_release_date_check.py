"""Đối chiếu ngày chiếu với TMDB: chỉ ghép đúng phim, phân biệt khớp / suất sớm / lệch."""

from datetime import date

import pytest

from app.clients.connectors import tmdb
from app.core.errors import UpstreamError
from app.services.press import release_date_check as check_module


def movie(i, title, day, original=None):
    return {"id": i, "title": title, "original_title": original or title, "release_date": day}


def test_pick_match_needs_same_title_with_diacritics_and_close_year():
    results = [movie(1, "Mẹ Mìn", "2019-01-01"), movie(2, "Mẹ Min", "2026-11-27"), movie(3, "MẸ MÌN!", "2026-11-27")]
    assert check_module.pick_match(results, "Mẹ Mìn (Kidnapper)", date(2026, 11, 27))["id"] == 3
    assert check_module.pick_match(results[:2], "Mẹ Mìn", date(2026, 11, 27)) is None
    assert (
        check_module.pick_match([movie(4, "Tên Quốc Tế", "2026-11-01", "Mẹ Mìn")], "Mẹ Mìn", date(2026, 11, 27))["id"]
        == 4
    )


@pytest.mark.parametrize(
    ("ours", "status"),
    [(date(2026, 11, 20), "match"), (date(2026, 11, 18), "premiere"), (date(2026, 11, 21), "mismatch")],
)
def test_judge_compares_theatrical_then_premiere(ours, status):
    dates = [{"date": "2026-11-18", "type": 1}, {"date": "2026-11-20", "type": 3}, {"date": "2027-01-01", "type": 4}]
    result = check_module.judge(ours, dates)
    assert result == {"status": status, "theatrical": ["2026-11-20"], "premieres": ["2026-11-18"]}


def test_judge_without_vietnamese_theatrical_date():
    assert check_module.judge(date(2026, 1, 1), [{"date": "2026-01-01", "type": 4}])["status"] == "no_vn_date"


@pytest.mark.asyncio
async def test_check_isolates_a_failing_movie(monkeypatch):
    async def search(query, **_):
        if query == "Lỗi":
            raise UpstreamError("TMDB down")
        return {"results": [movie(7, "Có Phim", "2026-10-30")] if query == "Có Phim" else []}

    async def release_dates(_id, region="VN"):
        return [{"date": "2026-10-30", "type": 3}]

    monkeypatch.setattr(tmdb, "search", search)
    monkeypatch.setattr(tmdb, "release_dates", release_dates)
    rows = await check_module.check(
        [
            {"id": str(i), "title": title, "released_at": date(2026, 10, 21)}
            for i, title in enumerate(["Có Phim", "Vắng", "Lỗi"])
        ]
    )
    assert [r["status"] for r in rows] == ["mismatch", "not_found", "error"]
    assert rows[0]["tmdb_id"] == 7 and rows[0]["theatrical"] == ["2026-10-30"]

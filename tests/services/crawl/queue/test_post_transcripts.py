import asyncio

from app.domain import platforms
from app.repositories.d1.posts import transcripts
from app.services.relevance.transcript import transcript_has_film_context

CON_MAT = {"title": "Con Mắt Thứ Ba", "slug": "con-mat-thu-ba", "director": "Hàm Trần"}


def _draft(text):
    return {"transcript": {"language": "vi", "generated": True, "text": text, "char_count": len(text)}}


def test_mapper_keeps_transcript_out_of_raw_fields():
    payload = {"video_id": "v1", "title": "Con Mắt Thứ Ba", "transcript": {"language": "vi", "text": "xin chào"}}
    draft = platforms.get_post_mapper("youtube")(payload)
    assert draft["transcript"] == {"language": "vi", "text": "xin chào"}
    assert platforms.get_post_mapper("youtube")({"video_id": "v2", "title": "x"})["transcript"] is None


def test_transcript_film_context_from_real_samples():
    # Đoạn đầu transcript thật (16/11/2026) của video về phim và video rác dưới phim Con Mắt Thứ Ba.
    assert transcript_has_film_context(
        _draft(
            "Đường đua phim Việt cuối năm vừa có thêm một cái tên đáng chú ý khi Con Mắt Thứ Ba chính thức tung trailer"
        ),
        CON_MAT,
    )
    assert not transcript_has_film_context(
        _draft("Người chồng vừa mới về đến nhà, tôi đã dùng con mắt thứ ba trên đầu soi xét. Rất nhanh chóng"),
        CON_MAT,
    )
    assert not transcript_has_film_context({"transcript": None}, CON_MAT)


def test_save_transcript_upserts_row(monkeypatch):
    calls = []

    async def fake_query(sql, params=None, **kwargs):
        calls.append((sql.split()[0], params))
        return []

    monkeypatch.setattr("app.repositories.d1.sql.d1_query", fake_query)
    ok = asyncio.run(
        transcripts.save_transcript("youtube", "v1", {"language": "vi", "text": " abc ", "char_count": 90})
    )
    assert ok
    assert [c[0] for c in calls] == ["INSERT"]
    assert calls[0][1][:6] == ["youtube", "v1", "vi", 0, "abc", 90]
    assert not asyncio.run(transcripts.save_transcript("youtube", "v1", {"text": "  "}))

"""Khối thông tin phim: bản tiếng Việt cho prompt, bản tiếng Anh giữ nguyên cho spider-hub (parse theo nhãn)."""

from app.ai.domain.movie_context import movie_context_block, movie_context_block_for_spider

MOVIE = {
    "title": "Mẹ Mìn",
    "released_at": "2026-10-23T00:00:00",
    "director": "Đạo diễn A",
    "cast": ["A", "B", "C"],
}


def test_prompt_block_uses_vietnamese_labels():
    block = movie_context_block(MOVIE, max_cast=2)

    assert block.splitlines()[0] == "PHIM MỤC TIÊU: Mẹ Mìn"
    assert "Ngày khởi chiếu: 2026-10-23" in block
    assert "Diễn viên: A, B (+1 người nữa)" in block


def test_spider_block_keeps_english_labels():
    block = movie_context_block_for_spider(MOVIE, max_cast=2)

    assert block.splitlines()[0] == "TARGET FILM: Mẹ Mìn"
    assert "Release date: 2026-10-23" in block
    assert "Director: Đạo diễn A" in block
    assert "Cast: A, B (+1 more)" in block

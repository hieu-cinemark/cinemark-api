from __future__ import annotations

from collections.abc import Sequence

from app.ml.embedding import DIM, embed_texts


class E5Embedder:
    """Bộ embed văn bản bằng model E5 (bọc hàm embed_texts để dùng qua giao diện retrieval)."""

    dim = DIM

    def embed(self, texts: Sequence[str]) -> list[list[float]]:
        """Embed danh sách văn bản, trả về list vector (rỗng nếu không có văn bản)."""

        if not texts:
            return []

        return embed_texts(list(texts)).tolist()

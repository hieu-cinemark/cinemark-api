"""Truy hồi ngữ cảnh cho LLM (RAG).

Interface ở `base.py` (`Embedder`, `VectorStore`, `Retriever`, `build_context`); bản cài đặt: `e5_embedder.py` (bọc
`app.ml.embedding`), `qdrant_store.py` (kho vector Qdrant), `retriever.py`, và `factory.py` dựng client Qdrant. Kết quả truy hồi
chèn vào prompt qua `build_context`.
Xem `README.md` cùng thư mục.
"""

from app.ai.retrieval.base import Document, Embedder, Retriever, ScoredDocument, VectorStore, build_context

__all__ = ["Document", "Embedder", "Retriever", "ScoredDocument", "VectorStore", "build_context"]

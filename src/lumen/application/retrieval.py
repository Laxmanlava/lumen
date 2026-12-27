"""Shared hybrid retrieval and context construction."""
from __future__ import annotations

from lumen.agents.knowledge_assistant.index import hybrid_rank
from lumen.application.contracts import RetrievalResult
from lumen.application.ports import ChunkStore, Embedder


class RetrievalService:
    def __init__(self, chunks: ChunkStore, embedder: Embedder, top_k: int = 6, alpha: float = 0.65):
        if top_k < 1:
            raise ValueError("top_k must be positive")
        self.chunks = chunks
        self.embedder = embedder
        self.top_k = top_k
        self.alpha = alpha

    def retrieve(self, query: str) -> RetrievalResult:
        chunks = self.chunks.load_chunks()
        if not chunks:
            return RetrievalResult()
        vectors = self.embedder.embed([query])
        if len(vectors) != 1:
            raise RuntimeError(f"Expected one query embedding, received {len(vectors)}")
        ranked = hybrid_rank(query, vectors[0], chunks, k=self.top_k, alpha=self.alpha)
        context = "\n\n".join(
            f"[doc:{chunk['chunk_id']}] {chunk['title']}\n{chunk['content']}" for chunk in ranked
        )
        return RetrievalResult(
            chunks=ranked,
            context=context,
            allowed_citations=frozenset(chunk["chunk_id"] for chunk in ranked),
        )

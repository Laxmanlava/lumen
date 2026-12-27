"""Infrastructure contracts for dependency-injected assistant services."""
from __future__ import annotations

from typing import Any, Protocol


class Embedder(Protocol):
    def embed(self, texts: list[str]) -> list[list[float]]: ...


class ChatModel(Protocol):
    def complete(self, messages: list[dict[str, str]], *, max_tokens: int, temperature: float) -> str: ...


class SqlExecutor(Protocol):
    def query(self, statement: str) -> list[dict[str, Any]]: ...


class ChunkStore(Protocol):
    def load_chunks(self) -> list[dict]: ...

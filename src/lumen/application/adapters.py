"""Databricks infrastructure adapters. Instances are created once by the runtime factory."""
from __future__ import annotations

import json
import logging
import os
import threading
import time
from typing import Any

from lumen.agents.knowledge_assistant.index import embed
from lumen.agents.tools import WarehouseBackend, validate_readonly
from lumen.application.ports import ChatModel, ChunkStore, Embedder, SqlExecutor
from lumen.application.telemetry import current_request

log = logging.getLogger(__name__)


class DatabricksEmbeddingAdapter(Embedder):
    def __init__(self, client, endpoint: str):
        self.client, self.endpoint = client, endpoint

    def embed(self, texts: list[str]) -> list[list[float]]:
        return embed(texts, client=self.client, endpoint=self.endpoint)


class DatabricksChatAdapter(ChatModel):
    def __init__(self, client, endpoint: str, max_attempts: int = 3, retry_delay_seconds: float = 0.2):
        if max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        self.client, self.endpoint = client, endpoint
        self.max_attempts, self.retry_delay_seconds = max_attempts, retry_delay_seconds

    def complete(self, messages: list[dict[str, str]], *, max_tokens: int, temperature: float) -> str:
        for attempt in range(self.max_attempts):
            started = time.monotonic()
            try:
                response = self.client.api_client.do(
                    "POST", f"/serving-endpoints/{self.endpoint}/invocations",
                    body={"messages": messages, "max_tokens": max_tokens, "temperature": temperature},
                )
                break
            except Exception as exc:  # SDK error types vary across workspace runtimes.
                status_code = getattr(exc, "status_code", None) or getattr(exc, "status", None)
                transient = status_code in {408, 429, 500, 502, 503, 504} or any(
                    marker in type(exc).__name__.lower() for marker in
                    ("timeout", "deadline", "connection", "temporarily", "unavailable", "toomanyrequests")
                )
                if not transient or attempt + 1 >= self.max_attempts:
                    raise
                time.sleep(min(self.retry_delay_seconds * (2 ** attempt), 1.0))
            finally:
                elapsed_ms = round((time.monotonic() - started) * 1000, 2)
        try:
            usage = response.get("usage") or {}
            request = current_request()
            if request is not None:
                request.record_tokens(usage.get("prompt_tokens", usage.get("input_tokens")),
                                      usage.get("completion_tokens", usage.get("output_tokens")))
            log.info("model_call_complete", extra={
                "correlation_id": request.correlation_id if request else None,
                "endpoint": self.endpoint,
                "latency_ms": elapsed_ms,
                "input_tokens": usage.get("prompt_tokens", usage.get("input_tokens")),
                "output_tokens": usage.get("completion_tokens", usage.get("output_tokens")),
            })
            return response["choices"][0]["message"]["content"]
        except (KeyError, IndexError, TypeError) as exc:
            raise RuntimeError(f"Unexpected response from chat endpoint {self.endpoint!r}") from exc


class DatabricksSqlAdapter(SqlExecutor):
    def __init__(self, client, warehouse_id: str, row_limit: int = 1000):
        if not warehouse_id:
            raise ValueError("LUMEN_WAREHOUSE_ID is not configured")
        self.backend = WarehouseBackend(warehouse_id, client=client, row_limit=row_limit)

    def query(self, statement: str) -> list[dict[str, Any]]:
        validate_readonly(statement)
        return self.backend.sql(statement)


class DatabricksChunkStore(ChunkStore):
    """Read and cache the indexed corpus; the SQL connection/client is shared with other adapters."""
    def __init__(self, sql: SqlExecutor, catalog: str, ttl_seconds: int = 300):
        self.sql, self.catalog, self.ttl_seconds = sql, catalog, ttl_seconds
        self._lock = threading.RLock()
        self._cached_at = 0.0
        self._chunks: list[dict] | None = None

    def load_chunks(self) -> list[dict]:
        with self._lock:
            if self._chunks is not None and time.monotonic() - self._cached_at < self.ttl_seconds:
                return self._chunks
            rows = self.sql.query(
                f"SELECT chunk_id, title, content, doc_type, embedding FROM `{self.catalog}`.ai.ka_chunks LIMIT 1000"
            )
            chunks = []
            for source in rows:
                row = dict(source)
                vector = row.get("embedding")
                if isinstance(vector, str):
                    vector = json.loads(vector)
                if not isinstance(vector, (list, tuple)):
                    raise RuntimeError(f"Knowledge chunk {row.get('chunk_id')!r} has no embedding vector")
                row["embedding"] = [float(value) for value in vector]
                chunks.append(row)
            self._chunks, self._cached_at = chunks, time.monotonic()
            return chunks


def build_databricks_services(*, client=None, catalog: str | None = None, warehouse_id: str | None = None,
                              chat_endpoint: str | None = None, embedding_endpoint: str | None = None):
    """Build one app service graph and share a single WorkspaceClient across all adapters."""
    if client is None:
        from databricks.sdk import WorkspaceClient
        from databricks.sdk.core import Config
        client = WorkspaceClient(config=Config(http_timeout_seconds=15, retry_timeout_seconds=10))
    catalog = catalog or os.getenv("LUMEN_CATALOG", "lumen_dev")
    warehouse_id = warehouse_id or os.getenv("LUMEN_WAREHOUSE_ID", "")
    chat_endpoint = chat_endpoint or os.getenv("LUMEN_CHAT_ENDPOINT", "databricks-gpt-oss-120b")
    embedding_endpoint = embedding_endpoint or os.getenv("LUMEN_EMBED_ENDPOINT", "databricks-gte-large-en")
    from lumen.application.diagnostics import DiagnosticsService
    from lumen.application.answer import AnswerService
    from lumen.application.retrieval import RetrievalService
    from lumen.application.safety import SafetyService

    sql = DatabricksSqlAdapter(client, warehouse_id)
    safety = SafetyService()
    retrieval = RetrievalService(DatabricksChunkStore(sql, catalog), DatabricksEmbeddingAdapter(client, embedding_endpoint))
    diagnostics = DiagnosticsService(sql, catalog)
    answer = AnswerService(safety, DatabricksChatAdapter(client, chat_endpoint))
    from lumen.application.business import BusinessAssistant
    return BusinessAssistant(safety=safety, retrieval=retrieval, diagnostics=diagnostics, answer=answer)


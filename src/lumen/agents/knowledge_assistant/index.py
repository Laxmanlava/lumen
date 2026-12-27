"""Embeddings stored in Delta (default) with brute-force cosine similarity, which is fine up to about 100k chunks.
Optional: Databricks Vector Search Delta Sync index for larger corpora (set use_vector_search=True)."""
from __future__ import annotations

import math
import re
from collections import Counter

from lumen.common.config import load_models_config


def embed(texts: list[str], batch_size: int = 8, *, client=None, endpoint: str | None = None) -> list[list[float]]:
    """Embed texts in small requests to keep serving calls within endpoint limits."""
    if batch_size < 1:
        raise ValueError("batch_size must be positive")
    if not texts:
        return []
    ep = endpoint or load_models_config()["embeddings"]["endpoint"]
    if client is None:
        from databricks.sdk import WorkspaceClient
        client = WorkspaceClient()
    out = []
    for i in range(0, len(texts), batch_size):
        batch = texts[i:i + batch_size]
        r = client.serving_endpoints.query(name=ep, input=batch)
        embeddings = [d.embedding for d in r.data]
        if len(embeddings) != len(batch):
            raise RuntimeError(
                f"Embedding endpoint {ep!r} returned {len(embeddings)} vectors "
                f"for {len(batch)} inputs"
            )
        out.extend(embeddings)
    return out


def write_index(spark, cfg, chunks: list[dict]) -> int:
    from pyspark.sql.types import ArrayType, DoubleType, StringType, StructField, StructType

    vecs = embed([f"{c['title']}\n{c['content']}" for c in chunks])
    if len(vecs) != len(chunks):
        raise RuntimeError(f"Received {len(vecs)} embeddings for {len(chunks)} chunks")
    rows = [dict(c, embedding=[float(value) for value in vector]) for c, vector in zip(chunks, vecs)]
    schema = StructType([
        StructField("chunk_id", StringType(), False),
        StructField("doc_id", StringType(), False),
        StructField("title", StringType(), False),
        StructField("content", StringType(), False),
        StructField("doc_type", StringType(), False),
        StructField("app", StringType(), False),
        StructField("embedding", ArrayType(DoubleType(), containsNull=False), False),
    ])
    tbl = cfg.fq("ai", "ka_chunks")
    spark.createDataFrame(rows, schema=schema).write.mode("overwrite").option("overwriteSchema", "true") \
         .option("delta.enableChangeDataFeed", "true").saveAsTable(tbl)
    return len(rows)


def cosine(a, b) -> float:
    num = sum(x * y for x, y in zip(a, b))
    return num / (math.sqrt(sum(x * x for x in a)) * math.sqrt(sum(y * y for y in b)) + 1e-9)


_TOK = re.compile(r"[a-z0-9_\-]+")


def bm25_scores(query: str, docs: list[str], k1: float = 1.4, b: float = 0.75) -> list[float]:
    toks = [_TOK.findall(d.lower()) for d in docs]
    q = _TOK.findall(query.lower())
    N, avg = len(docs), sum(map(len, toks)) / max(1, len(docs))
    df = Counter(t for d in toks for t in set(d))
    scores = []
    for d in toks:
        tf = Counter(d)
        s = 0.0
        for t in q:
            if t in tf:
                idf = math.log(1 + (N - df[t] + 0.5) / (df[t] + 0.5))
                s += idf * tf[t] * (k1 + 1) / (tf[t] + k1 * (1 - b + b * len(d) / avg))
        scores.append(s)
    return scores


def hybrid_rank(query: str, qvec, chunks: list[dict], k: int = 6, alpha: float = 0.65) -> list[dict]:
    """Reciprocal-rank fusion of dense and BM25 scores."""
    dense = [cosine(qvec, c["embedding"]) for c in chunks] if qvec is not None else [0.0] * len(chunks)
    sparse = bm25_scores(query, [c["title"] + " " + c["content"] for c in chunks])
    rd = {i: r for r, i in enumerate(sorted(range(len(chunks)), key=lambda i: -dense[i]))}
    rs = {i: r for r, i in enumerate(sorted(range(len(chunks)), key=lambda i: -sparse[i]))}
    fused = sorted(range(len(chunks)), key=lambda i: -(alpha / (60 + rd[i]) + (1 - alpha) / (60 + rs[i])))
    return [chunks[i] for i in fused[:k]]

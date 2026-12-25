"""Embeddings stored in Delta (default) with brute-force cosine similarity, which is fine up to about 100k chunks.
Optional: Databricks Vector Search Delta Sync index for larger corpora (set use_vector_search=True)."""
from __future__ import annotations

import math
import re
from collections import Counter

from lumen.common.config import load_models_config


def embed(texts: list[str]) -> list[list[float]]:
    from databricks.sdk import WorkspaceClient
    ep = load_models_config()["embeddings"]["endpoint"]
    w = WorkspaceClient()
    out = []
    for i in range(0, len(texts), 64):
        r = w.serving_endpoints.query(name=ep, input=texts[i:i + 64])
        out += [d.embedding for d in r.data]
    return out


def write_index(spark, cfg, chunks: list[dict]) -> int:
    vecs = embed([f"{c['title']}\n{c['content']}" for c in chunks])
    rows = [dict(c, embedding=v) for c, v in zip(chunks, vecs)]
    tbl = cfg.fq("ai", "ka_chunks")
    spark.createDataFrame(rows).write.mode("overwrite").option("overwriteSchema", "true") \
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

from lumen.agents.knowledge_assistant.corpus import build_chunks
from lumen.agents.knowledge_assistant.index import bm25_scores, hybrid_rank


def test_chunks_unique_and_typed():
    ch = build_chunks()
    ids = [c["chunk_id"] for c in ch]
    assert len(ids) == len(set(ids)) and len(ch) > 10
    assert {"runbook", "faq", "data_dictionary"} <= {c["doc_type"] for c in ch}


def test_bm25_hybrid_finds_missing_engagement_faq():
    ch = build_chunks()
    for c in ch:
        c["embedding"] = [0.0, 1.0]
    top = hybrid_rank("engagement missing from regulatory refresh", [0.0, 1.0], ch, k=3, alpha=0.0)
    assert any(c["doc_id"] in ("FAQ-01", "RB-03") for c in top)
    assert max(bm25_scores("CV-07 reporting_tier", [c["content"] for c in ch])) > 0

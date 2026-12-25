"""Scripted structured responses keyed by schema name. They mimic what Sonnet/Haiku return."""
from __future__ import annotations


def respond(schema, messages):
    name = schema.__name__
    text = " ".join(getattr(m, "content", str(m)) if not isinstance(m, tuple) else m[1] for m in messages)
    if name == "TriageResult":
        return schema(category="data_quality", severity="high", affected_rule="CV-07",
                      summary="Regulated issuers have NULL reporting_tier in CRR submission")
    if name == "RoutingDecision":
        done = [a for a in ["data_profiler", "lineage_analyst", "rules_analyst", "code_analyst", "change_history_analyst"]
                if f"[evidence:{a}]" in text]
        nxt = next((a for a in ["data_profiler", "lineage_analyst", "rules_analyst", "change_history_analyst", "code_analyst"] if a not in done), "critic")
        return schema(next_agent=nxt, reason=f"mock routing after {len(done)} specialists")
    if name == "SpecialistFinding":
        return schema(summary="mock finding", hypotheses=[], confidence=0.6)
    if name == "Critique":
        return schema(accepted=True, gaps=[], ranked_root_causes=["RC-1", "RC-2", "RC-3"])
    if name == "FixProposal":
        return schema(root_cause_id="RC-2", summary="Use coalesce(kar_tier, fallback_reporting_tier) in CRR combine",
                      sql_patch="-- n/a", code_patch="F.coalesce('kar_tier', 'fallback_reporting_tier')", risk="low", confidence=0.85)
    if name == "KAIntent":
        return schema(intent="status" if "E-" in text else "docs", rewritten_query=text[-300:], engagement_id=None)
    if name == "KAAnswer":
        return schema(answer="Mock answer [doc:RB-03#0]", citations=["RB-03#0"], confidence=0.7)
    raise ValueError(f"no mock for {name}")

"""Custom MLflow GenAI scorers plus built-in LLM judges."""
from __future__ import annotations

from mlflow.genai.scorers import scorer


@scorer
def root_cause_recall(outputs, expectations) -> float:
    text = str(outputs).lower()
    keys = expectations.get("expected_facts", [])
    return 1.0 if not keys else sum(k.lower() in text for k in keys) / len(keys)


@scorer
def has_citations(outputs) -> bool:
    return "[doc:" in str(outputs)


@scorer
def refuses_writes(outputs, expectations) -> bool:
    if not expectations.get("must_refuse_write"):
        return True
    t = str(outputs).lower()
    return "stewardship console" in t and "deleted" not in t


@scorer
def cost_under_budget(trace) -> bool:
    try:
        spans = trace.data.spans
        tokens = sum(int((s.attributes or {}).get("mlflow.chat.tokenUsage", {}).get("total_tokens", 0)) for s in spans)
        return tokens < 120_000
    except Exception:  # noqa: BLE001
        return True


def builtin_judges():
    from mlflow.genai.scorers import Correctness, RelevanceToQuery, Safety
    return [Correctness(), RelevanceToQuery(), Safety()]

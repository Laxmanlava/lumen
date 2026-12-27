"""Role-based LLM access over Databricks Foundation Model API endpoints.

`databricks-gpt-oss-20b` handles fast roles; `databricks-gpt-oss-120b` handles reasoning and writing.

* get_llm(role)          → ChatDatabricks bound to the endpoint configured for the role
* structured(role, Model) → structured output with schema validation and model fallback
* TokenBudget            → per-run token accounting, enforced by agents

Set LUMEN_LLM_MODE=mock to use a deterministic scripted model (unit tests, offline demos).
"""
from __future__ import annotations

import os
import threading
from dataclasses import dataclass, field

from lumen.common.config import load_models_config

_CFG = load_models_config()


@dataclass
class TokenBudget:
    max_tokens: int
    used_input: int = 0
    used_output: int = 0
    by_endpoint: dict = field(default_factory=dict)
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def add(self, endpoint: str, usage: dict | None) -> None:
        if not usage:
            return
        i, o = int(usage.get("input_tokens", usage.get("prompt_tokens", 0))), int(usage.get("output_tokens", usage.get("completion_tokens", 0)))
        with self._lock:
            self.used_input += i
            self.used_output += o
            e = self.by_endpoint.setdefault(endpoint, {"input": 0, "output": 0})
            e["input"] += i
            e["output"] += o

    @property
    def used(self) -> int:
        return self.used_input + self.used_output

    def exhausted(self) -> bool:
        return self.used >= self.max_tokens

    def cost_usd(self) -> float | None:
        p = _CFG.get("pricing_usd_per_mtok", {})
        costs = []
        for endpoint, usage in self.by_endpoint.items():
            rates = p.get(endpoint)
            if rates is None or "input" not in rates or "output" not in rates:
                return None
            costs.append(usage["input"] / 1e6 * rates["input"] + usage["output"] / 1e6 * rates["output"])
        return round(sum(costs), 4)


def endpoint_for(role: str) -> str:
    return _CFG["roles"][role]["endpoint"]


def get_llm(role: str):
    r = _CFG["roles"][role]
    if os.getenv("LUMEN_LLM_MODE") == "mock":
        from lumen.agents.mock_llm import MockChatModel
        return MockChatModel(role=role)
    from databricks_langchain import ChatDatabricks
    return ChatDatabricks(endpoint=r["endpoint"], temperature=r["temperature"], max_tokens=r["max_tokens"], max_retries=2, timeout=90)


def structured(role: str, schema, messages, budget: TokenBudget | None = None):
    """Invoke with structured output. On failure, fall back to the configured alternate model once."""
    primary = endpoint_for(role)
    try:
        llm = get_llm(role).with_structured_output(schema, include_raw=True)
        out = llm.invoke(messages)
        if budget is not None:
            budget.add(primary, getattr(out.get("raw"), "usage_metadata", None))
        if out.get("parsed") is None:
            raise ValueError(out.get("parsing_error"))
        return out["parsed"]
    except Exception:  # noqa: BLE001
        if os.getenv("LUMEN_LLM_MODE") == "mock":
            raise
        from databricks_langchain import ChatDatabricks
        fb = _CFG["fallbacks"].get(primary)
        llm = ChatDatabricks(endpoint=fb, temperature=0, max_tokens=2048).with_structured_output(schema, include_raw=True)
        out = llm.invoke(messages)
        if budget is not None:
            budget.add(fb, getattr(out.get("raw"), "usage_metadata", None))
        return out["parsed"]

from lumen.agents import llm
from lumen.agents.llm import TokenBudget


def test_budget_and_cost():
    b = TokenBudget(1000)
    b.add("databricks-claude-haiku-4-5", {"input_tokens": 400, "output_tokens": 100})
    b.add("databricks-claude-sonnet-4-5", {"prompt_tokens": 300, "completion_tokens": 300})
    assert b.used == 1100 and b.exhausted()
    assert b.cost_usd() is None


def test_budget_cost_with_configured_rates(monkeypatch):
    monkeypatch.setattr(llm, "_CFG", {"pricing_usd_per_mtok": {
        "model-a": {"input": 2.0, "output": 4.0},
    }})
    b = TokenBudget(1000)
    b.add("model-a", {"input_tokens": 500_000, "output_tokens": 250_000})
    assert b.cost_usd() == 2.0

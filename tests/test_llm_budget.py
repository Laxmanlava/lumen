from lumen.agents.llm import TokenBudget


def test_budget_and_cost():
    b = TokenBudget(1000)
    b.add("databricks-claude-haiku-4-5", {"input_tokens": 400, "output_tokens": 100})
    b.add("databricks-claude-sonnet-4-5", {"prompt_tokens": 300, "completion_tokens": 300})
    assert b.used == 1100 and b.exhausted()
    assert b.cost_usd() > 0

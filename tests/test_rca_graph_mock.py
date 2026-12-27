"""End-to-end graph test with the mock LLM and a fake SQL backend (needs langgraph + mlflow)."""
import pytest

pytest.importorskip("langgraph")
pytest.importorskip("mlflow")
pytestmark = pytest.mark.llm


class FakeBackend:
    def sql(self, q):
        if "kar_state" in q:
            return [{"kar_state": "kar_tier_null", "steward_touched": True, "orbit_fallback_available": True, "rows": 180},
                    {"kar_state": "kar_tier_null", "steward_touched": False, "orbit_fallback_available": True, "rows": 232}]
        return [{"x": 1}]


def test_graph_runs_to_interrupt_and_resumes():
    from langgraph.checkpoint.memory import MemorySaver

    from lumen.agents.llm import TokenBudget
    from lumen.agents.rca.graph import build_graph, resume_investigation, run_investigation
    from lumen.agents.rca.nodes import RCANodes
    from lumen.agents.tools import LumenTools

    written = []
    g = build_graph(RCANodes(LumenTools(FakeBackend(), "c"), TokenBudget(10**6), written.append), checkpointer=MemorySaver())
    state, cfg = run_investigation(g, "INC-T", "CV-07 failed")
    assert "__interrupt__" in state
    assert {"data_profiler", "change_history_analyst", "lineage_analyst"} <= set(state["visited"])
    state = resume_investigation(g, cfg, {"decision": "approve"})
    assert "__interrupt__" in state and not written
    final = resume_investigation(g, cfg, {"decision": "approve", "reviewer": "T"})
    assert final["approval"]["approved"] and len(written) == 3
    assert "RCA report" in final["report"]

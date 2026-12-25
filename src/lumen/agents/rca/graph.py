"""LangGraph StateGraph wiring for the multi-agent RCA system.

triage → supervisor ⇄ specialists (first round fans out in parallel with Send) → critic → fix_proposer
       → human_approval (interrupt) → report
"""
from __future__ import annotations

from langgraph.graph import END, START, StateGraph
from langgraph.types import Send

from lumen.agents.rca.nodes import MAX_CRITIC, RCANodes
from lumen.agents.rca.schemas import SPECIALISTS, RCAState

PARALLEL_FIRST_ROUND = ["data_profiler", "change_history_analyst", "lineage_analyst"]


def build_graph(nodes: RCANodes, checkpointer=None):
    g = StateGraph(RCAState)
    g.add_node("triage", nodes.triage)
    g.add_node("supervisor", nodes.supervisor)
    for s in SPECIALISTS:
        g.add_node(s, getattr(nodes, s))
    g.add_node("critic", nodes.critic)
    g.add_node("fix_proposer", nodes.fix_proposer)
    g.add_node("human_approval", nodes.human_approval)
    g.add_node("report", nodes.report)

    g.add_edge(START, "triage")

    def fan_out(state):
        # cheap, independent evidence gathering runs in parallel. Then the supervisor takes over.
        return [Send(a, state) for a in PARALLEL_FIRST_ROUND]

    g.add_conditional_edges("triage", fan_out, PARALLEL_FIRST_ROUND)
    for a in PARALLEL_FIRST_ROUND:
        g.add_edge(a, "supervisor")
    for s in SPECIALISTS:
        if s not in PARALLEL_FIRST_ROUND:
            g.add_edge(s, "supervisor")

    g.add_conditional_edges("supervisor", lambda s: s["next_agent"], SPECIALISTS + ["critic"])

    def after_critic(state):
        c = state.get("critique", {})
        if not c.get("accepted") and state.get("critic_rounds", 0) < MAX_CRITIC:
            return "supervisor"
        return "fix_proposer"

    g.add_conditional_edges("critic", after_critic, ["supervisor", "fix_proposer"])
    g.add_edge("fix_proposer", "human_approval")
    g.add_edge("human_approval", "report")
    g.add_edge("report", END)
    return g.compile(checkpointer=checkpointer)


def run_investigation(graph, incident_id: str, incident: str, thread_id: str | None = None):
    """Runs until the human-approval interrupt. Resume with resume_investigation()."""
    cfg = {"configurable": {"thread_id": thread_id or incident_id}, "recursion_limit": 50}
    return graph.invoke({"incident_id": incident_id, "incident": incident}, cfg), cfg


def resume_investigation(graph, cfg, decision: dict):
    from langgraph.types import Command
    return graph.invoke(Command(resume=decision), cfg)

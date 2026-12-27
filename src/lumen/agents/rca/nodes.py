"""LangGraph node implementations. Each specialist calls deterministic tools first (evidence), then one LLM call
to interpret them. Haiku interprets tabular evidence. Sonnet handles code and critique."""
from __future__ import annotations

import json

import mlflow
from langchain_core.messages import HumanMessage

from lumen.agents.llm import TokenBudget, structured
from lumen.agents.rca import prompts as P
from lumen.agents.rca.schemas import Critique, FixProposal, RoutingDecision, SpecialistFinding, TriageResult
from lumen.agents.tools import LumenTools

MAX_ITER, MAX_CRITIC = 8, 2


class RCANodes:
    def __init__(self, tools: LumenTools, budget: TokenBudget, proposal_writer=None):
        self.t, self.budget, self.writer = tools, budget, proposal_writer

    # ---------- helpers ----------
    @staticmethod
    def _fmt_evidence(ev: list[dict]) -> str:
        return "\n".join(f"[{i}] [evidence:{e['agent']}] {e['source']}: {e['observation'][:600]}" for i, e in enumerate(ev)) or "(none)"

    def _specialist(self, state, agent: str, role: str, observations: list[tuple[str, str, object]]):
        start = len(state.get("evidence", []))
        ev = [{"agent": agent, "source": s, "query_or_path": q, "observation": json.dumps(o, default=str)[:4000],
               "row_count": len(o) if isinstance(o, list) else None} for s, q, o in observations]
        prompt = P.SPECIALIST.format(agent=agent, incident=state["incident"],
                                     existing=[h["root_cause_id"] + ": " + h["statement"] for h in state.get("hypotheses", [])],
                                     observations=self._fmt_evidence(ev))
        f: SpecialistFinding = structured(role, SpecialistFinding, [HumanMessage(prompt)], self.budget)
        hyps = []
        for h in f.hypotheses:
            d = h.model_dump()
            d["supporting_evidence"] = [start + i for i in d["supporting_evidence"]]
            d["proposed_by"] = agent
            hyps.append(d)
        # only reducer-backed keys are returned: specialists run in parallel in the same superstep
        return {"evidence": ev, "hypotheses": hyps, "visited": [agent]}

    # ---------- nodes ----------
    @mlflow.trace(span_type="AGENT")
    def triage(self, state):
        r: TriageResult = structured("router", TriageResult, [HumanMessage(P.TRIAGE.format(incident=state["incident"]))], self.budget)
        return {"triage": r.model_dump(), "iterations": 0, "critic_rounds": 0}

    @mlflow.trace(span_type="AGENT")
    def supervisor(self, state):
        if state.get("iterations", 0) >= MAX_ITER or self.budget.exhausted():
            return {"next_agent": "critic", "iterations": state.get("iterations", 0) + 1}
        gaps = state.get("critique", {}).get("gaps", [])
        prompt = P.SUPERVISOR.format(incident=state["incident"], visited=state.get("visited", []),
                                     evidence=self._fmt_evidence(state.get("evidence", []))) + (f"\nCritic gaps: {gaps}" if gaps else "")
        d: RoutingDecision = structured("reasoner", RoutingDecision, [HumanMessage(prompt)], self.budget)
        nxt = d.next_agent
        if nxt != "critic" and nxt in state.get("visited", []) and not gaps:
            nxt = "critic"  # guard against loops
        return {"next_agent": nxt, "iterations": state.get("iterations", 0) + 1}

    @mlflow.trace(span_type="AGENT")
    def data_profiler(self, state):
        q = "profile_cv07()"
        return self._specialist(state, "data_profiler", "summariser", [
            ("tool:profile_cv07", q, self.t.profile_cv07()),
            ("tool:kar_history_for_failures", "kar_history_for_failures(20)", self.t.kar_history_for_failures(20)),
        ])

    @mlflow.trace(span_type="AGENT")
    def lineage_analyst(self, state):
        tbl = f"{self.t.cat}.gold.crr_submission"
        try:
            lin = self.t.get_table_lineage(tbl)
        except Exception as e:  # noqa: BLE001 - system tables may be unavailable
            lin = [{"error": str(e)[:200], "fallback": "static lineage from code: crr.combine reads silver.key_attribute_current, billing_attribute, entity_linkage"}]
        return self._specialist(state, "lineage_analyst", "summariser", [("system.access.table_lineage", tbl, lin)])

    @mlflow.trace(span_type="AGENT")
    def rules_analyst(self, state):
        return self._specialist(state, "rules_analyst", "reasoner", [
            ("tool:get_dq_results", "category=tier_attribute", self.t.get_dq_results("tier_attribute")),
            ("tool:get_dq_results", "category=duplicate", self.t.get_dq_results("duplicate")),
            ("code:quality/kar_validator.py", "quality/kar_validator.py", self.t.read_code_artifact("quality/kar_validator.py")),
        ])

    @mlflow.trace(span_type="AGENT")
    def change_history_analyst(self, state):
        return self._specialist(state, "change_history_analyst", "summariser", [
            ("tool:get_change_history", "column=reporting_tier", self.t.get_change_history("reporting_tier")),
        ])

    @mlflow.trace(span_type="AGENT")
    def code_analyst(self, state):
        files = ["gold/crr.py", "silver/stewardship_apply.py"]
        return self._specialist(state, "code_analyst", "coder", [(f"code:{f}", f, self.t.read_code_artifact(f)) for f in files])

    @mlflow.trace(span_type="AGENT")
    def critic(self, state):
        c: Critique = structured("reasoner", Critique, [HumanMessage(P.CRITIC.format(
            hypotheses=json.dumps(state.get("hypotheses", []), indent=1)[:12000], evidence=self._fmt_evidence(state.get("evidence", []))))], self.budget)
        return {"critique": c.model_dump(), "critic_rounds": state.get("critic_rounds", 0) + 1}

    @mlflow.trace(span_type="AGENT")
    def fix_proposer(self, state):
        ranked = state["critique"].get("ranked_root_causes", [])[:3]
        hyps = {h["root_cause_id"]: h for h in state.get("hypotheses", [])}
        code = self.t.read_code_artifact("gold/crr.py")[:6000] + "\n" + self.t.read_code_artifact("silver/stewardship_apply.py")[:4000]
        fixes = []
        for rc in ranked:
            fp: FixProposal = structured("coder", FixProposal, [HumanMessage(P.FIX.format(rc=rc, hypothesis=hyps.get(rc, {}), code=code))], self.budget)
            fixes.append(fp.model_dump())
        return {"fixes": fixes}

    def human_approval(self, state):
        from langgraph.types import interrupt
        while True:
            decision = interrupt({"incident_id": state["incident_id"], "fixes": state.get("fixes", []),
                                  "question": "Approve or reject these fixes. A reviewer identity is required."})
            if (isinstance(decision, dict) and decision.get("decision") in {"approve", "reject"}
                    and isinstance(decision.get("reviewer"), str) and decision["reviewer"].strip()):
                return self.apply_approval(state, decision)

    def apply_approval(self, state, decision):
        """Apply an explicit, attributable decision to a persisted paused run payload."""
        if (not isinstance(decision, dict) or decision.get("decision") not in {"approve", "reject"}
                or not isinstance(decision.get("reviewer"), str) or not decision["reviewer"].strip()):
            raise ValueError("A reviewer identity and explicit approve/reject decision are required")
        approved = decision["decision"] == "approve"
        ids = []
        if approved:
            for f in state.get("fixes", []):
                ids.append(self.t.propose_fix(state["incident_id"], f["root_cause_id"], f["summary"], f["sql_patch"], f["code_patch"],
                                              f["confidence"], state.get("evidence", [])[:20], decision="approve",
                                              reviewer=decision["reviewer"], writer=self.writer))
        return {"approval": {"approved": approved, "decision": decision["decision"], "proposal_ids": ids,
                             "reviewer": decision["reviewer"], "comment": decision.get("comment", "")}}

    @mlflow.trace(span_type="AGENT")
    def report(self, state):
        lines = [f"# RCA report - {state['incident_id']}", "", f"**Incident**: {state['incident']}", "",
                 "## Ranked root causes"]
        hyps = {h["root_cause_id"]: h for h in state.get("hypotheses", [])}
        for i, rc in enumerate(state.get("critique", {}).get("ranked_root_causes", []), 1):
            h = hyps.get(rc, {})
            lines.append(f"{i}. **{rc}** ({h.get('layer', '?')}, confidence {h.get('confidence', 0):.2f}): {h.get('statement', '')}")
        lines += ["", "## Fix proposals"] + [f"* {f['root_cause_id']}: {f['summary']} (risk {f['risk']})" for f in state.get("fixes", [])]
        cost = self.budget.cost_usd()
        cost_text = "unknown" if cost is None else str(cost)
        lines += ["", f"**Approval**: {state.get('approval', {})}", f"**Tokens**: {self.budget.used}, est. cost USD {cost_text}"]
        return {"report": "\n".join(lines)}

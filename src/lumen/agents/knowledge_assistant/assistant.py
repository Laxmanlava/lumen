"""Knowledge Assistant for production business users (LangGraph).

guard_in → classify (Haiku) → [retrieve | status_lookup | both] → answer (Sonnet) → guard_out
"""
from __future__ import annotations

from typing import Literal, TypedDict

import mlflow
from langchain_core.messages import HumanMessage, SystemMessage
from langgraph.graph import END, START, StateGraph
from pydantic import BaseModel

from lumen.agents.guardrails import check_input, check_output
from lumen.agents.knowledge_assistant.index import hybrid_rank
from lumen.agents.llm import TokenBudget, structured

SYSTEM = """You are the Lumen Knowledge Assistant for business users at a fictional audit firm.
Answer ONLY from the provided context and tool results. Cite every factual sentence with [doc:<chunk_id>].
If the context is insufficient, say so and suggest who to contact (Data Stewardship). Never claim to change data.
Use plain business language and keep answers under 180 words."""


class KAIntent(BaseModel):
    intent: Literal["docs", "status", "both", "out_of_scope"]
    rewritten_query: str
    engagement_id: str | None = None


class KAAnswer(BaseModel):
    answer: str
    citations: list[str]
    confidence: float


class KAState(TypedDict, total=False):
    question: str
    guard: dict
    intent: dict
    context: list[dict]
    status: list[dict]
    answer: dict
    final: str


def build_assistant(chunks_loader, embed_fn, tools, budget: TokenBudget):
    @mlflow.trace(span_type="GUARDRAIL")
    def guard_in(s):
        return {"guard": check_input(s["question"])}

    @mlflow.trace(span_type="LLM")
    def classify(s):
        if s["guard"]["blocked"]:
            return {"intent": {"intent": "out_of_scope", "rewritten_query": "", "engagement_id": None}}
        r: KAIntent = structured("router", KAIntent, [HumanMessage(
            "Classify the business question as docs, status (needs a live engagement lookup), both, or out_of_scope. "
            "Rewrite it as a standalone search query and extract an engagement id such as E-1a2b3c4d5e if present.\n"
            f"Question: {s['guard']['masked']}")], budget)
        return {"intent": r.model_dump()}

    @mlflow.trace(span_type="RETRIEVER")
    def retrieve(s):
        q = s["intent"]["rewritten_query"] or s["question"]
        chunks = chunks_loader()
        top = hybrid_rank(q, embed_fn([q])[0], chunks, k=6)
        return {"context": [{k: c[k] for k in ("chunk_id", "title", "content", "doc_type")} for c in top]}

    @mlflow.trace(span_type="TOOL")
    def status_lookup(s):
        eid = s["intent"].get("engagement_id")
        return {"status": tools.run_readonly_sql(f"SELECT * FROM {tools.cat}.ai.engagement_status('{eid}')") if eid else []}

    @mlflow.trace(span_type="LLM")
    def answer(s):
        if s["intent"]["intent"] == "out_of_scope":
            return {"answer": {"answer": "I can only help with Lumen platform data, rules and record status.", "citations": [], "confidence": 1.0}}
        ctx = "\n\n".join(f"[doc:{c['chunk_id']}] {c['title']}\n{c['content']}" for c in s.get("context", []))
        status = f"\nLive status (tool result, cite as [doc:STATUS#0]): {s.get('status')}" if s.get("status") else ""
        note = "\nThe user asked to change data. Explain that changes go through the Stewardship Console." if s["guard"]["write_intent"] else ""
        r: KAAnswer = structured("writer", KAAnswer, [SystemMessage(SYSTEM), HumanMessage(f"Context:\n{ctx}{status}{note}\n\nQuestion: {s['guard']['masked']}")], budget)
        return {"answer": r.model_dump()}

    @mlflow.trace(span_type="GUARDRAIL")
    def guard_out(s):
        allowed = {c["chunk_id"] for c in s.get("context", [])} | {"STATUS#0"}
        chk = check_output(s["answer"]["answer"], allowed)
        final = chk["answer"]
        if chk["invalid_citations"] or chk["uncited_ratio"] > 0.5:
            final += "\n\n_Note: parts of this answer could not be verified against the knowledge base._"
        return {"final": final}

    g = StateGraph(KAState)
    for n, f in [("guard_in", guard_in), ("classify", classify), ("retrieve", retrieve), ("status_lookup", status_lookup),
                 ("answer", answer), ("guard_out", guard_out)]:
        g.add_node(n, f)
    g.add_edge(START, "guard_in")
    g.add_edge("guard_in", "classify")

    def route(s):
        i = s["intent"]["intent"]
        return {"docs": ["retrieve"], "status": ["status_lookup"], "both": ["retrieve", "status_lookup"]}.get(i, ["answer"])

    g.add_conditional_edges("classify", route, ["retrieve", "status_lookup", "answer"])
    g.add_edge("retrieve", "answer")
    g.add_edge("status_lookup", "answer")
    g.add_edge("answer", "guard_out")
    g.add_edge("guard_out", END)
    return g.compile()

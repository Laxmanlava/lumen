"""LangGraph orchestration over the shared Lumen application services."""
from __future__ import annotations

from typing import TypedDict

import mlflow
from langgraph.graph import END, START, StateGraph
from pydantic import BaseModel

from lumen.agents.llm import TokenBudget, structured
from lumen.application.answer import AnswerService
from lumen.application.contracts import DiagnosticResult, RetrievalResult
from lumen.application.diagnostics import DiagnosticsService
from lumen.application.intent import IntentSafetyPolicy
from lumen.application.ports import ChunkStore, Embedder
from lumen.application.retrieval import RetrievalService
from lumen.application.safety import SafetyService


class KAAnswer(BaseModel):
    answer: str
    citations: list[str]
    confidence: float


class KAState(TypedDict, total=False):
    question: str
    guard: dict
    intent: dict
    retrieval_result: RetrievalResult
    diagnostic_result: DiagnosticResult | None
    answer: dict
    final: str


class _CallableChunks(ChunkStore):
    def __init__(self, loader): self.loader = loader
    def load_chunks(self): return self.loader()


class _CallableEmbedder(Embedder):
    def __init__(self, fn): self.fn = fn
    def embed(self, texts): return self.fn(texts)


class _ToolSql:
    def __init__(self, tools): self.tools = tools
    def query(self, statement): return self.tools.run_readonly_sql(statement)


def build_assistant(chunks_loader=None, embed_fn=None, tools=None, budget: TokenBudget | None = None, *, services=None):
    """Build the graph. Production may inject the app's shared service graph; tests inject fakes."""
    budget = budget or TokenBudget(max_tokens=12000)
    if services is None:
        if chunks_loader is None or embed_fn is None or tools is None:
            raise ValueError("Provide services or chunks_loader, embed_fn and tools")
        safety = SafetyService()
        retrieval_service = RetrievalService(_CallableChunks(chunks_loader), _CallableEmbedder(embed_fn))
        diagnostics_service = DiagnosticsService(_ToolSql(tools), tools.cat)
        answer_service = AnswerService(safety)
        policy = IntentSafetyPolicy(safety, diagnostics_service)
    else:
        safety = services.safety
        retrieval_service = services.retrieval
        diagnostics_service = services.diagnostics
        answer_service = services.answer
        policy = services.policy

    @mlflow.trace(span_type="GUARDRAIL")
    def guard_in(state):
        assessment = policy.assess(state["question"])
        return {"guard": {"blocked": assessment.blocked, "write_intent": assessment.write_intent,
                          "masked": assessment.question},
                "intent": {"intent": assessment.intent}}

    @mlflow.trace(span_type="RETRIEVER")
    def retrieve(state):
        return {"retrieval_result": retrieval_service.retrieve(state["guard"]["masked"])}

    @mlflow.trace(span_type="TOOL")
    def status_lookup(state):
        result = diagnostics_service.for_question(state["guard"]["masked"])
        return {"diagnostic_result": result}

    @mlflow.trace(span_type="LLM")
    def answer(state):
        if state["intent"]["intent"] == "out_of_scope":
            response = safety.refuse_blocked() if state["guard"]["blocked"] else None
            if response is None:
                response = type("Response", (), {"answer": "I can only help with Lumen platform data, rules and record status.",
                                                   "citations": [], "confidence": 1.0})()
            return {"answer": {"answer": response.answer, "citations": response.citations,
                               "confidence": response.confidence}}

        retrieval = state.get("retrieval_result", RetrievalResult())
        diagnostics = state.get("diagnostic_result")

        def invoke(messages):
            from langchain_core.messages import HumanMessage, SystemMessage
            model_messages = [SystemMessage(m["content"]) if m["role"] == "system" else HumanMessage(m["content"])
                              for m in messages]
            return structured("writer", KAAnswer, model_messages, budget)

        response = answer_service.answer(state["guard"]["masked"], retrieval, diagnostics,
                                         write_intent=state["guard"]["write_intent"], invoke=invoke)
        return {"answer": {"answer": response.answer, "citations": response.citations,
                           "confidence": response.confidence}}

    @mlflow.trace(span_type="GUARDRAIL")
    def guard_out(state):
        allowed = set()
        retrieval = state.get("retrieval_result")
        if retrieval:
            allowed.update(retrieval.allowed_citations)
        if state.get("diagnostic_result") is not None:
            allowed.add("LIVE#0")
        checked = safety.validate(state["answer"]["answer"], allowed)
        return {"final": checked.answer}

    graph = StateGraph(KAState)
    for name, node in [("guard_in", guard_in), ("retrieve", retrieve),
                       ("status_lookup", status_lookup), ("answer", answer), ("guard_out", guard_out)]:
        graph.add_node(name, node)
    graph.add_edge(START, "guard_in")

    def route(state):
        intent = state["intent"]["intent"]
        return {"docs": ["retrieve"], "status": ["status_lookup"],
                "both": ["retrieve", "status_lookup"]}.get(intent, ["answer"])

    graph.add_conditional_edges("guard_in", route, ["retrieve", "status_lookup", "answer"])
    graph.add_edge("retrieve", "answer")
    graph.add_edge("status_lookup", "answer")
    graph.add_edge("answer", "guard_out")
    graph.add_edge("guard_out", END)
    return graph.compile()

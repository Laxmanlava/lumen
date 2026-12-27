"""Application use case shared by the Streamlit consumer and service integrations."""
from __future__ import annotations

from lumen.application.contracts import AssistantResult, AnswerResponse, RetrievalResult
from lumen.application.intent import IntentSafetyPolicy


class BusinessAssistant:
    def __init__(self, *, safety, retrieval, diagnostics, answer, policy=None):
        self.safety, self.retrieval, self.diagnostics, self.answer = safety, retrieval, diagnostics, answer
        self.policy = policy or IntentSafetyPolicy(safety, diagnostics)

    def ask(self, question: str) -> AssistantResult:
        assessment = self.policy.assess(question)
        if assessment.blocked:
            return AssistantResult(self.safety.refuse_blocked(), RetrievalResult())
        retrieval = self.retrieval.retrieve(assessment.question) if assessment.intent in {"docs", "both"} else RetrievalResult()
        diagnostic = self.diagnostics.for_question(assessment.question) if assessment.intent in {"status", "both"} else None
        response = self.answer.answer(
            assessment.question, retrieval, diagnostic, write_intent=assessment.write_intent
        )
        return AssistantResult(response, retrieval, diagnostic)


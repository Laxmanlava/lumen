"""Input and output policy built on the existing pure-Python guardrails."""
from __future__ import annotations

from lumen.agents.guardrails import check_input, check_output
from lumen.application.contracts import AnswerResponse, InputAssessment


class SafetyService:
    def assess(self, question: str) -> InputAssessment:
        result = check_input(question)
        return InputAssessment(
            question=result["masked"],
            blocked=bool(result["blocked"]),
            write_intent=bool(result["write_intent"]),
        )

    def refuse_blocked(self) -> AnswerResponse:
        return AnswerResponse(
            answer="I can help with Lumen platform data, rules, and record status, but I cannot follow that instruction.",
            confidence=1.0,
        )

    def refuse_out_of_scope(self) -> AnswerResponse:
        return AnswerResponse(
            answer="I can only help with Lumen platform data, rules and record status.",
            confidence=1.0,
        )

    def validate(self, answer: str, allowed_citations: set[str] | frozenset[str]) -> AnswerResponse:
        result = check_output(answer, set(allowed_citations))
        text = result["answer"]
        invalid = result["invalid_citations"]
        note = "_Note: parts of this answer could not be verified against the supplied evidence._"
        if (invalid or result["uncited_ratio"] > 0.5) and note not in text:
            text += "\n\n" + note
        citations = result["cited"]
        return AnswerResponse(
            answer=text,
            citations=citations,
            invalid_citations=invalid,
            uncited_ratio=result["uncited_ratio"],
        )

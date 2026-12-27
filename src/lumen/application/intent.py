"""One deterministic route and input-safety policy for Streamlit and LangGraph."""
from __future__ import annotations

from lumen.application.contracts import InputAssessment


class IntentSafetyPolicy:
    def __init__(self, safety, diagnostics):
        self.safety = safety
        self.diagnostics = diagnostics

    def assess(self, question: str) -> InputAssessment:
        checked = self.safety.assess(question)
        if checked.blocked:
            intent = "out_of_scope"
        elif self.diagnostics.should_investigate(checked.question):
            intent = "status" if self.diagnostics.has_engagement_id(checked.question) else "both"
        else:
            intent = "docs"
        return InputAssessment(
            question=checked.question,
            blocked=checked.blocked,
            write_intent=checked.write_intent,
            intent=intent,
        )

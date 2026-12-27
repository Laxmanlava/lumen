"""Grounded prompt construction and citation-aware response validation."""
from __future__ import annotations

import re
from collections.abc import Callable

from lumen.application.contracts import AnswerResponse, DiagnosticResult, RetrievalResult
from lumen.application.ports import ChatModel
from lumen.application.safety import SafetyService

SYSTEM = """You are the Lumen Knowledge Assistant for a fictional audit firm.
Answer only from supplied knowledge chunks and live query results. Cite knowledge claims with [doc:<chunk_id>] and live data with [doc:LIVE#0].
If the evidence does not contain the answer, say so and suggest contacting Data Stewardship.
Do not tell the user to run a lookup or tool that is not available in this chat.
Distinguish absence from the current CRR from a confirmed data defect. Treat linkage and quarantine as diagnostics, not exclusion causes, unless the supplied root-cause result says otherwise.
Never claim to change data. For write requests, explain that changes go through the Stewardship Console.
Keep answers under 180 words and use plain business language."""

_CITATION = re.compile(r"\[doc:([\w\-#.]+)\]")


class AnswerService:
    def __init__(self, safety: SafetyService, chat: ChatModel | None = None, max_tokens: int = 1200):
        self.safety = safety
        self.chat = chat
        self.max_tokens = max_tokens

    def messages(
        self,
        question: str,
        retrieval: RetrievalResult,
        diagnostics: DiagnosticResult | None = None,
        write_intent: bool = False,
    ) -> list[dict[str, str]]:
        evidence = f"Knowledge chunks:\n{retrieval.context}"
        if diagnostics is not None:
            live_evidence = diagnostics.evidence()
            if diagnostics.kind == "coverage":
                # The UI keeps all returned rows, while the model gets counts and a concise sample.
                live_evidence["rows"] = diagnostics.rows[:20]
                live_evidence["sample_size"] = len(live_evidence["rows"])
            evidence += f"\n\nLive data [doc:LIVE#0]:\n{live_evidence}"
        if write_intent:
            evidence += "\n\nThe user asked to change data. State that this assistant does not change records."
        return [
            {"role": "system", "content": SYSTEM},
            {"role": "user", "content": f"{evidence}\n\nQuestion: {question}"},
        ]

    def answer(
        self,
        question: str,
        retrieval: RetrievalResult,
        diagnostics: DiagnosticResult | None = None,
        write_intent: bool = False,
        invoke: Callable[[list[dict[str, str]]], object] | None = None,
    ) -> AnswerResponse:
        if not retrieval.chunks and diagnostics is None:
            return AnswerResponse(
                "I don't have relevant information in the knowledge base. Please contact Data Stewardship.",
                confidence=1.0,
            )
        if invoke is not None:
            caller = invoke
        elif self.chat is not None:
            caller = lambda messages: self.chat.complete(
                messages, max_tokens=self.max_tokens, temperature=0.1
            )
        else:
            caller = None
        if caller is None:
            raise RuntimeError("No answer model was provided")
        raw = caller(self.messages(question, retrieval, diagnostics, write_intent))
        answer, confidence = self._unpack(raw)
        allowed = set(retrieval.allowed_citations)
        if diagnostics is not None:
            allowed.add("LIVE#0")
        checked = self.safety.validate(answer, allowed)
        return AnswerResponse(
            answer=checked.answer,
            citations=checked.citations,
            confidence=confidence,
            invalid_citations=checked.invalid_citations,
            uncited_ratio=checked.uncited_ratio,
        )

    @staticmethod
    def _unpack(raw: object) -> tuple[str, float]:
        if isinstance(raw, str):
            return raw, 0.5
        if hasattr(raw, "model_dump"):
            raw = raw.model_dump()
        if isinstance(raw, dict):
            answer = str(raw.get("answer", ""))
            citations = raw.get("citations") or []
            if citations and not _CITATION.search(answer):
                answer += " " + " ".join(f"[doc:{citation}]" for citation in citations)
            try:
                confidence = float(raw.get("confidence", 0.5))
            except (TypeError, ValueError):
                confidence = 0.5
            return answer, confidence
        raise TypeError("Answer model returned an unsupported response contract")

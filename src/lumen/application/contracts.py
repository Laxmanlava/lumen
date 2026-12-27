"""Stable data contracts between assistant services and their consumers."""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class InputAssessment:
    question: str
    blocked: bool = False
    write_intent: bool = False
    intent: str = "docs"


@dataclass(frozen=True)
class RetrievalResult:
    chunks: list[dict] = field(default_factory=list)
    context: str = ""
    allowed_citations: frozenset[str] = frozenset()


@dataclass(frozen=True)
class DiagnosticResult:
    kind: str
    rows: list[dict] = field(default_factory=list)
    root_cause_counts: dict[str, int] = field(default_factory=dict)

    @property
    def count(self) -> int:
        return len(self.rows)

    def evidence(self) -> dict:
        return {
            "kind": self.kind,
            "count": self.count,
            "root_cause_counts": self.root_cause_counts,
            "rows": self.rows,
        }


@dataclass(frozen=True)
class AnswerResponse:
    answer: str
    citations: list[str] = field(default_factory=list)
    confidence: float = 0.0
    invalid_citations: list[str] = field(default_factory=list)
    uncited_ratio: float = 0.0


@dataclass(frozen=True)
class AssistantResult:
    response: AnswerResponse
    retrieval: RetrievalResult
    diagnostics: DiagnosticResult | None = None
